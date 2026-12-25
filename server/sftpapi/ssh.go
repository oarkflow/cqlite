package sftpapi

// Minimal SSH transport server (RFC 4253/4252/4254 subset) built only on
// the standard library. Negotiated algorithms, exactly:
//
//	kex:        curve25519-sha256 (RFC 8731; @libssh.org alias accepted)
//	host key:   ssh-ed25519
//	cipher:     aes256-gcm@openssh.com (RFC 5647 AEAD; length field is AAD)
//	mac:        implicit in AEAD (hmac-sha2-256 listed for negotiation)
//	compression: none
//	auth:       password (any user; see Config.Password)
//	channel:    one session channel, subsystem "sftp" only
//
// Deliberately not supported: publickey auth, shell/exec/pty, agent or TCP
// forwarding, rekeying (a second KEXINIT disconnects; OpenSSH's default
// RekeyLimit is far above an SFTP transfer session's needs, but a client
// configured with a tiny RekeyLimit will be disconnected), strict-kex
// extension (not advertised, clients fall back), multiple channels.

import (
	"bufio"
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"
)

// SSH message numbers (RFC 4253/4252/4254).
const (
	msgDisconnect      = 1
	msgIgnore          = 2
	msgDebug           = 4
	msgServiceRequest  = 5
	msgServiceAccept   = 6
	msgKexInit         = 20
	msgNewKeys         = 21
	msgKexECDHInit     = 30
	msgKexECDHReply    = 31
	msgUserauthRequest = 50
	msgUserauthFailure = 51
	msgUserauthSuccess = 52
	msgGlobalRequest   = 80
	msgRequestFailure  = 82
	msgChannelOpen     = 90
	msgChannelOpenConf = 91
	msgChannelOpenFail = 92
	msgChannelWindow   = 93
	msgChannelData     = 94
	msgChannelEOF      = 96
	msgChannelClose    = 97
	msgChannelRequest  = 98
	msgChannelSuccess  = 99
	msgChannelFailure  = 100
)

const serverVersion = "SSH-2.0-cqlite-sftp"

// --- wire encoding helpers -------------------------------------------------

func putUint32(b *bytes.Buffer, v uint32) {
	var tmp [4]byte
	binary.BigEndian.PutUint32(tmp[:], v)
	b.Write(tmp[:])
}

func putString(b *bytes.Buffer, s []byte) {
	putUint32(b, uint32(len(s)))
	b.Write(s)
}

func putNameList(b *bytes.Buffer, s string) { putString(b, []byte(s)) }

// putMpint encodes a non-negative big integer in SSH mpint format.
func putMpint(b *bytes.Buffer, v []byte) {
	v = bytes.TrimLeft(v, "\x00")
	if len(v) > 0 && v[0]&0x80 != 0 {
		putUint32(b, uint32(len(v)+1))
		b.WriteByte(0)
		b.Write(v)
		return
	}
	putString(b, v)
}

type parser struct {
	buf []byte
	err error
}

func (p *parser) byte() byte {
	if p.err != nil || len(p.buf) < 1 {
		p.err = io.ErrUnexpectedEOF
		return 0
	}
	v := p.buf[0]
	p.buf = p.buf[1:]
	return v
}

func (p *parser) boolean() bool { return p.byte() != 0 }

func (p *parser) uint32() uint32 {
	if p.err != nil || len(p.buf) < 4 {
		p.err = io.ErrUnexpectedEOF
		return 0
	}
	v := binary.BigEndian.Uint32(p.buf)
	p.buf = p.buf[4:]
	return v
}

func (p *parser) uint64() uint64 {
	if p.err != nil || len(p.buf) < 8 {
		p.err = io.ErrUnexpectedEOF
		return 0
	}
	v := binary.BigEndian.Uint64(p.buf)
	p.buf = p.buf[8:]
	return v
}

func (p *parser) str() []byte {
	n := p.uint32()
	if p.err != nil || uint64(n) > uint64(len(p.buf)) {
		p.err = io.ErrUnexpectedEOF
		return nil
	}
	v := p.buf[:n]
	p.buf = p.buf[n:]
	return v
}

func (p *parser) rest() []byte { v := p.buf; p.buf = nil; return v }

// --- connection ------------------------------------------------------------

type sshConn struct {
	conn    net.Conn
	br      *bufio.Reader
	cfg     Config
	hostKey ed25519.PrivateKey

	sendMu     sync.Mutex
	sendAEAD   cipher.AEAD
	sendNonce  []byte
	recvAEAD   cipher.AEAD
	recvNonce  []byte
	sessionID  []byte
	authed     bool
	user       string
	authTries  int
	chanOpen   bool
	peerChan   uint32 // client's channel number (recipient for our sends)
	peerMaxPkt uint32
	closeSent  bool

	winMu      sync.Mutex
	winCond    *sync.Cond
	peerWindow int64
	winClosed  bool

	sftpIn   *dataBuffer
	sftpDone chan struct{}
}

func (c *sshConn) writePacket(payload []byte) error {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	block := 8
	overhead := 4 // plaintext: length field counts toward block alignment
	if c.sendAEAD != nil {
		// AEAD: the length field is plaintext AAD; OpenSSH aligns the
		// encrypted portion (packet_length) itself to the block size.
		block = 16
		overhead = 0
	}
	padding := block - (overhead+1+len(payload))%block
	if padding < 4 {
		padding += block
	}
	pktLen := 1 + len(payload) + padding
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(pktLen))
	body := make([]byte, 0, pktLen)
	body = append(body, byte(padding))
	body = append(body, payload...)
	pad := make([]byte, padding)
	if _, err := rand.Read(pad); err != nil {
		return err
	}
	body = append(body, pad...)
	c.conn.SetWriteDeadline(time.Now().Add(2 * time.Minute))
	if c.sendAEAD == nil {
		if _, err := c.conn.Write(hdr[:]); err != nil {
			return err
		}
		_, err := c.conn.Write(body)
		return err
	}
	sealed := c.sendAEAD.Seal(nil, c.sendNonce, body, hdr[:])
	incNonce(c.sendNonce)
	if _, err := c.conn.Write(hdr[:]); err != nil {
		return err
	}
	_, err := c.conn.Write(sealed)
	return err
}

func incNonce(n []byte) {
	for i := len(n) - 1; i >= 0; i-- {
		n[i]++
		if n[i] != 0 {
			break
		}
	}
}

func (c *sshConn) readPacket() ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
		return nil, err
	}
	pktLen := binary.BigEndian.Uint32(hdr[:])
	if pktLen < 5 || pktLen > 1<<20 {
		return nil, fmt.Errorf("sftpapi: bad packet length %d", pktLen)
	}
	if c.recvAEAD == nil {
		body := make([]byte, pktLen)
		if _, err := io.ReadFull(c.br, body); err != nil {
			return nil, err
		}
		padLen := int(body[0])
		if 1+padLen > len(body) {
			return nil, errors.New("sftpapi: bad padding")
		}
		return body[1 : len(body)-padLen], nil
	}
	sealed := make([]byte, int(pktLen)+c.recvAEAD.Overhead())
	if _, err := io.ReadFull(c.br, sealed); err != nil {
		return nil, err
	}
	body, err := c.recvAEAD.Open(nil, c.recvNonce, sealed, hdr[:])
	incNonce(c.recvNonce)
	if err != nil {
		return nil, fmt.Errorf("sftpapi: decrypt: %w", err)
	}
	padLen := int(body[0])
	if 1+padLen > len(body) {
		return nil, errors.New("sftpapi: bad padding")
	}
	return body[1 : len(body)-padLen], nil
}

func (c *sshConn) disconnect(reason string) {
	var b bytes.Buffer
	b.WriteByte(msgDisconnect)
	putUint32(&b, 11) // SSH_DISCONNECT_BY_APPLICATION
	putString(&b, []byte(reason))
	putString(&b, nil)
	c.writePacket(b.Bytes())
}

// handshake performs version exchange and key exchange, then returns with
// encryption active in both directions.
func (c *sshConn) handshake() error {
	c.conn.SetDeadline(time.Now().Add(30 * time.Second))
	defer c.conn.SetDeadline(time.Time{})
	if _, err := io.WriteString(c.conn, serverVersion+"\r\n"); err != nil {
		return err
	}
	// Client version: tolerate preamble lines not starting with SSH-.
	var clientVersion string
	for i := 0; i < 50; i++ {
		line, err := c.br.ReadString('\n')
		if err != nil {
			return err
		}
		line = strings.TrimRight(line, "\r\n")
		if strings.HasPrefix(line, "SSH-") {
			clientVersion = line
			break
		}
	}
	if clientVersion == "" {
		return errors.New("sftpapi: no SSH version from client")
	}

	// Our KEXINIT.
	var is bytes.Buffer
	is.WriteByte(msgKexInit)
	cookie := make([]byte, 16)
	rand.Read(cookie)
	is.Write(cookie)
	putNameList(&is, "curve25519-sha256,curve25519-sha256@libssh.org")
	putNameList(&is, "ssh-ed25519")
	putNameList(&is, "aes256-gcm@openssh.com")
	putNameList(&is, "aes256-gcm@openssh.com")
	putNameList(&is, "hmac-sha2-256")
	putNameList(&is, "hmac-sha2-256")
	putNameList(&is, "none")
	putNameList(&is, "none")
	putNameList(&is, "")
	putNameList(&is, "")
	is.WriteByte(0) // first_kex_packet_follows
	putUint32(&is, 0)
	ourKexInit := is.Bytes()
	if err := c.writePacket(ourKexInit); err != nil {
		return err
	}

	// Client KEXINIT.
	clientKexInit, err := c.readPacket()
	if err != nil {
		return err
	}
	if len(clientKexInit) == 0 || clientKexInit[0] != msgKexInit {
		return errors.New("sftpapi: expected KEXINIT")
	}
	p := &parser{buf: clientKexInit[1:]}
	if len(p.buf) < 16 {
		return errors.New("sftpapi: short KEXINIT")
	}
	p.buf = p.buf[16:] // cookie
	lists := make([]string, 10)
	for i := range lists {
		lists[i] = string(p.str())
	}
	guessFollows := p.boolean()
	if p.err != nil {
		return p.err
	}
	if !nameListHas(lists[0], "curve25519-sha256") && !nameListHas(lists[0], "curve25519-sha256@libssh.org") {
		c.disconnect("no common kex algorithm (need curve25519-sha256)")
		return errors.New("sftpapi: no common kex")
	}
	if !nameListHas(lists[1], "ssh-ed25519") {
		c.disconnect("no common host key algorithm (need ssh-ed25519)")
		return errors.New("sftpapi: no common host key")
	}
	if !nameListHas(lists[2], "aes256-gcm@openssh.com") || !nameListHas(lists[3], "aes256-gcm@openssh.com") {
		c.disconnect("no common cipher (need aes256-gcm@openssh.com)")
		return errors.New("sftpapi: no common cipher")
	}
	// If the client guessed the kex algorithm and guessed wrong (its first
	// choice is not curve25519), one guessed packet follows and must be
	// skipped (RFC 4253 §7.1).
	if guessFollows {
		first := strings.Split(lists[0], ",")[0]
		if first != "curve25519-sha256" && first != "curve25519-sha256@libssh.org" {
			if _, err := c.readPacket(); err != nil {
				return err
			}
		}
	}

	// KEX_ECDH_INIT.
	initPkt, err := c.readPacket()
	if err != nil {
		return err
	}
	if len(initPkt) == 0 || initPkt[0] != msgKexECDHInit {
		return fmt.Errorf("sftpapi: expected KEX_ECDH_INIT, got %d", initPkt[0])
	}
	p = &parser{buf: initPkt[1:]}
	qc := p.str()
	if p.err != nil || len(qc) != 32 {
		return errors.New("sftpapi: bad client ephemeral key")
	}
	priv, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	peerPub, err := ecdh.X25519().NewPublicKey(qc)
	if err != nil {
		return err
	}
	shared, err := priv.ECDH(peerPub)
	if err != nil {
		return err
	}
	qs := priv.PublicKey().Bytes()

	// Host key blob K_S.
	var ks bytes.Buffer
	putString(&ks, []byte("ssh-ed25519"))
	putString(&ks, []byte(c.hostKey.Public().(ed25519.PublicKey)))

	// Exchange hash H (RFC 8731 §3).
	h := sha256.New()
	for _, s := range [][]byte{
		[]byte(clientVersion), []byte(serverVersion),
		clientKexInit, ourKexInit, ks.Bytes(), qc, qs,
	} {
		var lb [4]byte
		binary.BigEndian.PutUint32(lb[:], uint32(len(s)))
		h.Write(lb[:])
		h.Write(s)
	}
	var kb bytes.Buffer
	putMpint(&kb, shared)
	h.Write(kb.Bytes())
	exchangeHash := h.Sum(nil)
	c.sessionID = exchangeHash

	sig := ed25519.Sign(c.hostKey, exchangeHash)
	var sigBlob bytes.Buffer
	putString(&sigBlob, []byte("ssh-ed25519"))
	putString(&sigBlob, sig)

	var reply bytes.Buffer
	reply.WriteByte(msgKexECDHReply)
	putString(&reply, ks.Bytes())
	putString(&reply, qs)
	putString(&reply, sigBlob.Bytes())
	if err := c.writePacket(reply.Bytes()); err != nil {
		return err
	}

	// Derive keys (RFC 4253 §7.2). HASH = SHA-256.
	derive := func(letter byte, n int) []byte {
		var out []byte
		var prev []byte
		for len(out) < n {
			hh := sha256.New()
			hh.Write(kb.Bytes())
			hh.Write(exchangeHash)
			if prev == nil {
				hh.Write([]byte{letter})
				hh.Write(c.sessionID)
			} else {
				hh.Write(prev)
			}
			prev = hh.Sum(nil)
			out = append(out, prev...)
		}
		return out[:n]
	}
	ivC2S := derive('A', 12)
	ivS2C := derive('B', 12)
	keyC2S := derive('C', 32)
	keyS2C := derive('D', 32)

	// NEWKEYS: ours first (then encrypt), then client's (then decrypt).
	if err := c.writePacket([]byte{msgNewKeys}); err != nil {
		return err
	}
	block, err := aes.NewCipher(keyS2C)
	if err != nil {
		return err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return err
	}
	c.sendMu.Lock()
	c.sendAEAD = gcm
	c.sendNonce = append([]byte(nil), ivS2C...)
	c.sendMu.Unlock()

	nk, err := c.readPacket()
	if err != nil {
		return err
	}
	if len(nk) == 0 || nk[0] != msgNewKeys {
		return errors.New("sftpapi: expected NEWKEYS")
	}
	block, err = aes.NewCipher(keyC2S)
	if err != nil {
		return err
	}
	gcm, err = cipher.NewGCM(block)
	if err != nil {
		return err
	}
	c.recvAEAD = gcm
	c.recvNonce = append([]byte(nil), ivC2S...)
	return nil
}

func nameListHas(list, name string) bool {
	for _, n := range strings.Split(list, ",") {
		if n == name {
			return true
		}
	}
	return false
}

// sendChannelData sends SFTP bytes respecting the peer's window and max
// packet size; blocks until window is available (window-adjust packets are
// processed by the read loop goroutine, so this cannot deadlock).
func (c *sshConn) sendChannelData(data []byte) error {
	for len(data) > 0 {
		chunk := len(data)
		if max := int(c.peerMaxPkt); max > 0 && chunk > max {
			chunk = max
		}
		if chunk > 32768 {
			chunk = 32768
		}
		c.winMu.Lock()
		for c.peerWindow <= 0 && !c.winClosed {
			c.winCond.Wait()
		}
		if c.winClosed {
			c.winMu.Unlock()
			return errors.New("sftpapi: channel closed")
		}
		if int64(chunk) > c.peerWindow {
			chunk = int(c.peerWindow)
		}
		c.peerWindow -= int64(chunk)
		c.winMu.Unlock()

		var b bytes.Buffer
		b.WriteByte(msgChannelData)
		putUint32(&b, c.peerChan)
		putString(&b, data[:chunk])
		if err := c.writePacket(b.Bytes()); err != nil {
			return err
		}
		data = data[chunk:]
	}
	return nil
}

func (c *sshConn) sendWindowAdjust(n uint32) {
	var b bytes.Buffer
	b.WriteByte(msgChannelWindow)
	putUint32(&b, c.peerChan)
	putUint32(&b, n)
	c.writePacket(b.Bytes())
}

// serve runs auth + channel dispatch until disconnect. SFTP processing runs
// in its own goroutine fed by sftpIn.
func (c *sshConn) serve() {
	defer c.conn.Close()
	c.winCond = sync.NewCond(&c.winMu)
	if err := c.handshake(); err != nil {
		return
	}
	for {
		pkt, err := c.readPacket()
		if err != nil || len(pkt) == 0 {
			c.closeSFTP()
			return
		}
		switch pkt[0] {
		case msgDisconnect:
			c.closeSFTP()
			return
		case msgIgnore, msgDebug:
		case msgKexInit:
			c.disconnect("rekey not supported")
			c.closeSFTP()
			return
		case msgServiceRequest:
			p := &parser{buf: pkt[1:]}
			svc := string(p.str())
			var b bytes.Buffer
			b.WriteByte(msgServiceAccept)
			putString(&b, []byte(svc))
			c.writePacket(b.Bytes())
		case msgUserauthRequest:
			if !c.handleAuth(pkt[1:]) {
				c.closeSFTP()
				return
			}
		case msgGlobalRequest:
			p := &parser{buf: pkt[1:]}
			p.str()
			if p.boolean() {
				c.writePacket([]byte{msgRequestFailure})
			}
		case msgChannelOpen:
			c.handleChannelOpen(pkt[1:])
		case msgChannelWindow:
			p := &parser{buf: pkt[1:]}
			p.uint32()
			add := p.uint32()
			c.winMu.Lock()
			c.peerWindow += int64(add)
			c.winCond.Broadcast()
			c.winMu.Unlock()
		case msgChannelData:
			p := &parser{buf: pkt[1:]}
			p.uint32()
			data := p.str()
			if c.sftpIn != nil && p.err == nil {
				c.sftpIn.Write(data)
			}
		case msgChannelEOF:
			c.closeSFTP()
		case msgChannelClose:
			c.closeSFTP()
			c.sendClose()
			return
		case msgChannelRequest:
			c.handleChannelRequest(pkt[1:])
		default:
			// Unknown message: ignore (RFC 4253 §11.4 would send
			// UNIMPLEMENTED; ignoring is safer with OpenSSH extensions).
		}
	}
}

func (c *sshConn) closeSFTP() {
	c.winMu.Lock()
	c.winClosed = true
	c.winCond.Broadcast()
	c.winMu.Unlock()
	if c.sftpIn != nil {
		c.sftpIn.Close()
	}
}

func (c *sshConn) sendClose() {
	c.sendMu.Lock()
	already := c.closeSent
	c.closeSent = true
	c.sendMu.Unlock()
	if already || !c.chanOpen {
		return
	}
	var b bytes.Buffer
	b.WriteByte(msgChannelClose)
	putUint32(&b, c.peerChan)
	c.writePacket(b.Bytes())
}

// handleAuth returns false when the connection should be dropped.
func (c *sshConn) handleAuth(buf []byte) bool {
	p := &parser{buf: buf}
	user := string(p.str())
	p.str() // service
	method := string(p.str())
	if p.err != nil {
		return false
	}
	fail := func() {
		var b bytes.Buffer
		b.WriteByte(msgUserauthFailure)
		putString(&b, []byte("password"))
		b.WriteByte(0)
		c.writePacket(b.Bytes())
	}
	switch method {
	case "password":
		p.boolean() // changing password flag
		pw := p.str()
		if p.err != nil {
			return false
		}
		c.authTries++
		if c.authTries > 10 {
			c.disconnect("too many auth attempts")
			return false
		}
		if c.cfg.Password == "" ||
			subtle.ConstantTimeCompare(pw, []byte(c.cfg.Password)) == 1 {
			c.authed = true
			c.user = user
			c.writePacket([]byte{msgUserauthSuccess})
			return true
		}
		fail()
		return true
	default:
		// "none", "publickey", "keyboard-interactive", ...: advertise
		// password only, client falls through to it.
		fail()
		return true
	}
}

func (c *sshConn) handleChannelOpen(buf []byte) {
	p := &parser{buf: buf}
	chanType := string(p.str())
	sender := p.uint32()
	window := p.uint32()
	maxPkt := p.uint32()
	if p.err != nil {
		return
	}
	if chanType != "session" || !c.authed || c.chanOpen {
		var b bytes.Buffer
		b.WriteByte(msgChannelOpenFail)
		putUint32(&b, sender)
		putUint32(&b, 3) // SSH_OPEN_UNKNOWN_CHANNEL_TYPE / administratively prohibited
		putString(&b, []byte("only one authenticated session channel"))
		putString(&b, nil)
		c.writePacket(b.Bytes())
		return
	}
	c.chanOpen = true
	c.peerChan = sender
	c.peerMaxPkt = maxPkt
	c.winMu.Lock()
	c.peerWindow = int64(window)
	c.winMu.Unlock()
	var b bytes.Buffer
	b.WriteByte(msgChannelOpenConf)
	putUint32(&b, sender)
	putUint32(&b, 0)     // our channel number
	putUint32(&b, 1<<21) // initial window 2 MiB
	putUint32(&b, 32768) // max packet
	c.writePacket(b.Bytes())
}

func (c *sshConn) handleChannelRequest(buf []byte) {
	p := &parser{buf: buf}
	p.uint32() // recipient
	reqType := string(p.str())
	wantReply := p.boolean()
	reply := func(ok bool) {
		if !wantReply {
			return
		}
		var b bytes.Buffer
		if ok {
			b.WriteByte(msgChannelSuccess)
		} else {
			b.WriteByte(msgChannelFailure)
		}
		putUint32(&b, c.peerChan)
		c.writePacket(b.Bytes())
	}
	switch reqType {
	case "subsystem":
		name := string(p.str())
		if name != "sftp" || c.sftpIn != nil {
			reply(false)
			return
		}
		c.sftpIn = newDataBuffer()
		c.sftpDone = make(chan struct{})
		srv := newSFTPServer(c.cfg, c)
		go func() {
			defer close(c.sftpDone)
			srv.run(c.sftpIn)
			// SFTP stream ended: EOF + close to client.
			var b bytes.Buffer
			b.WriteByte(msgChannelEOF)
			putUint32(&b, c.peerChan)
			c.writePacket(b.Bytes())
			c.sendClose()
		}()
		reply(true)
	default:
		// env, pty-req, shell, exec, window-change, signal, ...
		reply(false)
	}
}

// dataBuffer is an unbounded blocking byte queue between the SSH read loop
// and the SFTP goroutine. Unbounded is safe because the client is limited
// by the window we advertise and only replenish as the SFTP goroutine
// consumes.
type dataBuffer struct {
	mu     sync.Mutex
	cond   *sync.Cond
	buf    []byte
	closed bool
}

func newDataBuffer() *dataBuffer {
	d := &dataBuffer{}
	d.cond = sync.NewCond(&d.mu)
	return d
}

func (d *dataBuffer) Write(p []byte) {
	d.mu.Lock()
	if !d.closed {
		d.buf = append(d.buf, p...)
		d.cond.Broadcast()
	}
	d.mu.Unlock()
}

func (d *dataBuffer) Close() {
	d.mu.Lock()
	d.closed = true
	d.cond.Broadcast()
	d.mu.Unlock()
}

func (d *dataBuffer) Read(p []byte) (int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for len(d.buf) == 0 && !d.closed {
		d.cond.Wait()
	}
	if len(d.buf) == 0 {
		return 0, io.EOF
	}
	n := copy(p, d.buf)
	d.buf = d.buf[n:]
	if len(d.buf) == 0 {
		d.buf = nil
	}
	return n, nil
}
