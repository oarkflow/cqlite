package pager

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"

	"github.com/oarkflow/cqlite/internal/page"
)

const (
	recordHeaderMagic = "SQLTREC1"
	recordPageMagic   = "SQLTROW1"
	// v2 packs many records per page as a framed stream
	// (uvarint length + payload) flowing across page boundaries, instead
	// of one record per page. v1 files remain readable.
	recordHeaderMagicV2 = "SQLTREC2"
	recordPageMagicV2   = "SQLTROW2"
	maxRecordPayload    = 256 << 20
)

type Record struct {
	Key    int64  `json:"key"`
	Values []byte `json:"values"`
}

func (p *Pager) WriteRecords(records []Record) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cache.invalidate()
	if p.pageSize <= page.HeaderSize+16 {
		return errors.New("page size too small")
	}
	// Build the framed stream: uvarint(payloadLen) + payload per record.
	var stream []byte
	var lenBuf [binary.MaxVarintLen64]byte
	for _, rec := range records {
		v, err := p.opts.seal(rec.Values)
		if err != nil {
			return err
		}
		payload := encodeRecord(Record{Key: rec.Key, Values: v})
		if len(payload) > maxRecordPayload {
			return errors.New("record payload too large")
		}
		n := binary.PutUvarint(lenBuf[:], uint64(len(payload)))
		stream = append(stream, lenBuf[:n]...)
		stream = append(stream, payload...)
	}
	chunk := p.pageSize - page.HeaderSize - 8
	pageCount := 1 + (len(stream)+chunk-1)/chunk
	if len(stream) == 0 {
		pageCount = 1
	}
	encodedPage := make([]byte, p.pageSize)
	header := page.New(1, p.pageSize)
	copy(header.Data[0:8], []byte(recordHeaderMagicV2))
	binary.LittleEndian.PutUint64(header.Data[8:16], uint64(len(records)))
	binary.LittleEndian.PutUint64(header.Data[16:24], uint64(len(stream)))
	if err := page.EncodeInto(header, p.pageSize, encodedPage); err != nil {
		return err
	}
	if _, err := p.file.WriteAt(encodedPage, 0); err != nil {
		return err
	}
	pageData := make([]byte, p.pageSize-page.HeaderSize)
	for i := 1; i < pageCount; i++ {
		clear(pageData)
		copy(pageData[0:8], []byte(recordPageMagicV2))
		begin := (i - 1) * chunk
		end := begin + chunk
		if end > len(stream) {
			end = len(stream)
		}
		copy(pageData[8:], stream[begin:end])
		pg := page.Page{ID: page.ID(i + 1), Data: pageData}
		if err := page.EncodeInto(pg, p.pageSize, encodedPage); err != nil {
			return err
		}
		if _, err := p.file.WriteAt(encodedPage, int64(i)*int64(p.pageSize)); err != nil {
			return err
		}
	}
	if err := p.file.Truncate(int64(pageCount) * int64(p.pageSize)); err != nil {
		return err
	}
	if !p.opts.NoSync {
		if err := p.file.Sync(); err != nil {
			return err
		}
	}
	p.refreshCacheStampLocked()
	if p.opts.NoSync {
		return nil
	}
	return syncDirFromFile(p.path)
}

func (p *Pager) ReadRecords() ([]Record, error) {
	pages, err := p.readAllRecordPages()
	if err != nil {
		return nil, err
	}
	if len(pages) == 0 {
		return nil, errors.New("not a record pager")
	}
	header := pages[0]
	if string(header.Data[0:8]) == recordHeaderMagicV2 {
		return p.readRecordsV2(pages)
	}
	if string(header.Data[0:8]) != recordHeaderMagic {
		return nil, errors.New("not a record pager")
	}
	n := int(binary.LittleEndian.Uint64(header.Data[8:16]))
	records := make([]Record, 0, n)
	nextPage := page.ID(2)
	for i := 0; i < n; i++ {
		payload, used, err := readRecordPayloadFromPages(pages, nextPage, p.pageSize)
		if err != nil {
			return nil, err
		}
		rec, err := decodeRecord(payload)
		if err != nil {
			return nil, err
		}
		if rec.Values, err = p.opts.open(rec.Values); err != nil {
			return nil, err
		}
		records = append(records, rec)
		nextPage += page.ID(used)
	}
	return records, nil
}

// VerifyPages reads every page once, checking its checksum and id, without
// keeping them. It is how a lazily loaded table is validated at open.
func (p *Pager) VerifyPages() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	info, err := p.file.Stat()
	if err != nil {
		return err
	}
	size := info.Size()
	if size == 0 {
		return nil
	}
	if size%int64(p.pageSize) != 0 {
		return errors.New("pager file is not page aligned")
	}
	buf := make([]byte, p.pageSize)
	for off := int64(0); off < size; off += int64(p.pageSize) {
		if _, err := p.file.ReadAt(buf, off); err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		pg, err := page.Decode(buf)
		if err != nil {
			return err
		}
		if pg.ID != page.ID(off/int64(p.pageSize)+1) {
			return errors.New("page id mismatch")
		}
	}
	return nil
}

// EachRecord streams the records to fn in order without holding the file in
// memory: pages are read one at a time and a record is decoded as soon as its
// frame is complete. Legacy (non-packed) files fall back to ReadRecords.
func (p *Pager) EachRecord(fn func(Record) error) error {
	header, err := p.Read(1)
	if err != nil {
		return err
	}
	if string(header.Data[0:8]) != recordHeaderMagicV2 {
		records, err := p.ReadRecords()
		if err != nil {
			return err
		}
		for _, rec := range records {
			if err := fn(rec); err != nil {
				return err
			}
		}
		return nil
	}
	n := int(binary.LittleEndian.Uint64(header.Data[8:16]))
	streamLen := int(binary.LittleEndian.Uint64(header.Data[16:24]))
	chunk := p.pageSize - page.HeaderSize - 8
	if chunk <= 0 || n < 0 || streamLen < 0 {
		return errors.New("invalid v2 record header")
	}
	var buf []byte
	raw := make([]byte, p.pageSize) // reused for every page
	read, next, done := 0, page.ID(2), 0
	for done < n {
		length, k := binary.Uvarint(buf)
		if k < 0 {
			return errors.New("invalid v2 record frame")
		}
		if k == 0 || int(length) > len(buf)-k {
			if length > maxRecordPayload && k > 0 {
				return errors.New("invalid v2 record frame")
			}
			if read >= streamLen {
				return errors.New("truncated v2 record stream")
			}
			pg, err := p.readUncached(next, raw)
			if err != nil {
				return err
			}
			if string(pg.Data[0:8]) != recordPageMagicV2 {
				return errors.New("invalid v2 record page")
			}
			take := chunk
			if rem := streamLen - read; rem < take {
				take = rem
			}
			buf = append(buf, pg.Data[8:8+take]...)
			read += take
			next++
			continue
		}
		rec, err := decodeRecord(buf[k : k+int(length)])
		if err != nil {
			return err
		}
		if rec.Values, err = p.opts.open(rec.Values); err != nil {
			return err
		}
		if err := fn(rec); err != nil {
			return err
		}
		buf = append(buf[:0], buf[k+int(length):]...)
		done++
	}
	return nil
}

func (p *Pager) ReadRecordCount() (int, error) {
	header, err := p.Read(1)
	if err != nil {
		return 0, err
	}
	magic := string(header.Data[0:8])
	if magic != recordHeaderMagic && magic != recordHeaderMagicV2 {
		return 0, errors.New("not a record pager")
	}
	return int(binary.LittleEndian.Uint64(header.Data[8:16])), nil
}

func (p *Pager) ReadRecordAtOrdinal(ord int) (Record, bool, error) {
	if ord < 0 {
		return Record{}, false, nil
	}
	if header, err := p.Read(1); err == nil && string(header.Data[0:8]) == recordHeaderMagicV2 {
		records, err := p.ReadRecords()
		if err != nil {
			return Record{}, false, err
		}
		if ord >= len(records) {
			return Record{}, false, nil
		}
		return records[ord], true, nil
	}
	payload, _, err := p.readRecordPayload(page.ID(ord + 2))
	if err != nil {
		return Record{}, false, err
	}
	rec, err := decodeRecord(payload)
	if err != nil {
		return Record{}, false, err
	}
	if rec.Values, err = p.opts.open(rec.Values); err != nil {
		return Record{}, false, err
	}
	return rec, true, nil
}

func (p *Pager) readAllRecordPages() ([]page.Page, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	info, err := p.file.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() == 0 {
		return nil, nil
	}
	if info.Size()%int64(p.pageSize) != 0 {
		return nil, errors.New("pager file is not page aligned")
	}
	raw := make([]byte, int(info.Size()))
	if _, err := p.file.ReadAt(raw, 0); err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	pages := make([]page.Page, 0, len(raw)/p.pageSize)
	for off := 0; off < len(raw); off += p.pageSize {
		pg, err := page.Decode(raw[off : off+p.pageSize])
		if err != nil {
			return nil, err
		}
		if pg.ID != page.ID(off/p.pageSize+1) {
			return nil, errors.New("page id mismatch")
		}
		pages = append(pages, pg)
	}
	return pages, nil
}

func (p *Pager) writeRecordPayload(start page.ID, rec Record, pageData, encodedPage []byte) (int, error) {
	chunkSize := p.pageSize - page.HeaderSize - 16
	if chunkSize <= 0 {
		return 0, errors.New("page size too small for record")
	}
	recordSize := 12 + len(rec.Values)
	if recordSize > maxRecordPayload {
		return 0, errors.New("record payload too large")
	}
	count := (recordSize + chunkSize - 1) / chunkSize
	if count == 0 {
		count = 1
	}
	var recordHeader [12]byte
	binary.LittleEndian.PutUint64(recordHeader[0:8], uint64(rec.Key))
	binary.LittleEndian.PutUint32(recordHeader[8:12], uint32(len(rec.Values)))
	for i := 0; i < count; i++ {
		begin := i * chunkSize
		end := begin + chunkSize
		if end > recordSize {
			end = recordSize
		}
		clear(pageData)
		copy(pageData[0:8], []byte(recordPageMagic))
		if i == 0 {
			binary.LittleEndian.PutUint64(pageData[8:16], uint64(recordSize))
		}
		copyRecordBytes(pageData[16:], begin, end, recordHeader[:], rec.Values)
		pg := page.Page{ID: start + page.ID(i), Data: pageData}
		if err := page.EncodeInto(pg, p.pageSize, encodedPage); err != nil {
			return 0, err
		}
		n, err := p.file.WriteAt(encodedPage, int64(pg.ID-1)*int64(p.pageSize))
		if err != nil {
			return 0, err
		}
		if n != len(encodedPage) {
			return 0, io.ErrShortWrite
		}
	}
	return count, nil
}

func copyRecordBytes(dst []byte, begin, end int, header []byte, values []byte) {
	if begin < len(header) {
		headerEnd := end
		if headerEnd > len(header) {
			headerEnd = len(header)
		}
		headerBytes := headerEnd - begin
		copy(dst[:headerBytes], header[begin:headerEnd])
		dst = dst[headerBytes:]
		begin = headerEnd
	}
	if begin < end {
		valueBegin := begin - 12
		copy(dst, values[valueBegin:valueBegin+end-begin])
	}
}

func (p *Pager) readRecordPayload(start page.ID) ([]byte, int, error) {
	first, err := p.Read(start)
	if err != nil {
		return nil, 0, err
	}
	if string(first.Data[0:8]) != recordPageMagic {
		return nil, 0, errors.New("invalid record page")
	}
	size := int(binary.LittleEndian.Uint64(first.Data[8:16]))
	if size < 0 || size > maxRecordPayload {
		return nil, 0, errors.New("invalid record size")
	}
	chunkSize := p.pageSize - page.HeaderSize - 16
	if chunkSize <= 0 {
		return nil, 0, errors.New("page size too small for record")
	}
	count := (size + chunkSize - 1) / chunkSize
	if count == 0 {
		count = 1
	}
	info, err := p.file.Stat()
	if err != nil {
		return nil, 0, err
	}
	if int64(start+page.ID(count)-1)*int64(p.pageSize) > info.Size() {
		return nil, 0, errors.New("invalid record overflow page")
	}
	out := make([]byte, 0, size)
	for i := 0; i < count; i++ {
		pg := first
		if i > 0 {
			pg, err = p.Read(start + page.ID(i))
			if err != nil {
				return nil, 0, err
			}
			if string(pg.Data[0:8]) != recordPageMagic {
				return nil, 0, errors.New("invalid record overflow page")
			}
		}
		remaining := size - len(out)
		n := chunkSize
		if remaining < n {
			n = remaining
		}
		out = append(out, pg.Data[16:16+n]...)
	}
	return out, count, nil
}

func readRecordPayloadFromPages(pages []page.Page, start page.ID, pageSize int) ([]byte, int, error) {
	firstIdx := int(start) - 1
	if firstIdx < 0 || firstIdx >= len(pages) {
		return nil, 0, errors.New("invalid record page")
	}
	first := pages[firstIdx]
	if string(first.Data[0:8]) != recordPageMagic {
		return nil, 0, errors.New("invalid record page")
	}
	size := int(binary.LittleEndian.Uint64(first.Data[8:16]))
	if size < 0 || size > maxRecordPayload {
		return nil, 0, errors.New("invalid record size")
	}
	chunkSize := pageSize - page.HeaderSize - 16
	if chunkSize <= 0 {
		return nil, 0, errors.New("page size too small for record")
	}
	count := (size + chunkSize - 1) / chunkSize
	if count == 0 {
		count = 1
	}
	if firstIdx+count > len(pages) {
		return nil, 0, errors.New("invalid record overflow page")
	}
	out := make([]byte, 0, size)
	for i := 0; i < count; i++ {
		idx := firstIdx + i
		if idx < 0 || idx >= len(pages) {
			return nil, 0, errors.New("invalid record overflow page")
		}
		pg := pages[idx]
		if i > 0 && string(pg.Data[0:8]) != recordPageMagic {
			return nil, 0, errors.New("invalid record overflow page")
		}
		remaining := size - len(out)
		n := chunkSize
		if remaining < n {
			n = remaining
		}
		out = append(out, pg.Data[16:16+n]...)
	}
	return out, count, nil
}

func encodeRecord(rec Record) []byte {
	out := make([]byte, 12+len(rec.Values))
	binary.LittleEndian.PutUint64(out[0:8], uint64(rec.Key))
	binary.LittleEndian.PutUint32(out[8:12], uint32(len(rec.Values)))
	copy(out[12:], rec.Values)
	return out
}

// isBinaryRecord reports whether data has the binary layout: an 8-byte key,
// a 4-byte value length, then exactly that many value bytes. The first byte is
// the low byte of the key, so it can legitimately be '{' (rowid 123, 379, ...);
// only the exact length match distinguishes a binary record from a legacy JSON
// one, whose bytes 8..12 are ASCII and never equal the remaining length.
func isBinaryRecord(data []byte) bool {
	return len(data) >= 12 && int(binary.LittleEndian.Uint32(data[8:12])) == len(data)-12
}

func decodeRecord(data []byte) (Record, error) {
	if len(data) > 0 && data[0] == '{' && !isBinaryRecord(data) {
		var rec Record
		if err := json.Unmarshal(data, &rec); err != nil {
			return Record{}, err
		}
		return rec, nil
	}
	if len(data) < 12 {
		return Record{}, errors.New("truncated record payload")
	}
	n := int(binary.LittleEndian.Uint32(data[8:12]))
	if n < 0 || n > len(data)-12 {
		return Record{}, errors.New("invalid record payload length")
	}
	return Record{
		Key:    int64(binary.LittleEndian.Uint64(data[0:8])),
		Values: append([]byte(nil), data[12:12+n]...),
	}, nil
}

// readRecordsV2 decodes the packed v2 stream from already-read pages.
func (p *Pager) readRecordsV2(pages []page.Page) ([]Record, error) {
	header := pages[0]
	n := int(binary.LittleEndian.Uint64(header.Data[8:16]))
	streamLen := int(binary.LittleEndian.Uint64(header.Data[16:24]))
	chunk := p.pageSize - page.HeaderSize - 8
	if chunk <= 0 || n < 0 || streamLen < 0 {
		return nil, errors.New("invalid v2 record header")
	}
	stream := make([]byte, 0, streamLen)
	for i := 1; i < len(pages) && len(stream) < streamLen; i++ {
		if string(pages[i].Data[0:8]) != recordPageMagicV2 {
			return nil, errors.New("invalid v2 record page")
		}
		take := chunk
		if remaining := streamLen - len(stream); remaining < take {
			take = remaining
		}
		stream = append(stream, pages[i].Data[8:8+take]...)
	}
	if len(stream) != streamLen {
		return nil, errors.New("truncated v2 record stream")
	}
	records := make([]Record, 0, n)
	rest := stream
	for len(records) < n {
		length, consumed := binary.Uvarint(rest)
		if consumed <= 0 || length > maxRecordPayload || int(length) > len(rest)-consumed {
			return nil, errors.New("invalid v2 record frame")
		}
		rec, err := decodeRecord(rest[consumed : consumed+int(length)])
		if err != nil {
			return nil, err
		}
		if rec.Values, err = p.opts.open(rec.Values); err != nil {
			return nil, err
		}
		records = append(records, rec)
		rest = rest[consumed+int(length):]
	}
	return records, nil
}

// RecordWriter streams records into a v2 packed record file without
// materializing the whole framed stream in memory. Pages are written as
// they fill; the header page is finalized on Close.
type RecordWriter struct {
	p         *Pager
	chunk     int
	buf       []byte // pending stream bytes not yet flushed to a page
	pageData  []byte
	encoded   []byte
	nextPage  int // 1-based page id of next data page
	count     int
	streamLen int64
	err       error
	out       []byte // encoded pages pending one batched WriteAt
	outStart  int64  // file offset of out[0]
}

func (p *Pager) NewRecordWriter() (*RecordWriter, error) {
	if p.pageSize <= page.HeaderSize+16 {
		return nil, errors.New("page size too small")
	}
	p.mu.Lock()
	p.cache.invalidate()
	return &RecordWriter{
		p:        p,
		chunk:    p.pageSize - page.HeaderSize - 8,
		pageData: make([]byte, p.pageSize-page.HeaderSize),
		encoded:  make([]byte, p.pageSize),
		nextPage: 2,
	}, nil
}

func (w *RecordWriter) Write(rec Record) error {
	if w.err != nil {
		return w.err
	}
	v, err := w.p.opts.seal(rec.Values)
	if err != nil {
		w.err = err
		return err
	}
	payloadLen := 12 + len(v)
	if payloadLen > maxRecordPayload {
		w.err = errors.New("record payload too large")
		return w.err
	}
	var lenBuf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(lenBuf[:], uint64(payloadLen))
	w.buf = append(w.buf, lenBuf[:n]...)
	var hdr [12]byte
	binary.LittleEndian.PutUint64(hdr[0:8], uint64(rec.Key))
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(len(v)))
	w.buf = append(w.buf, hdr[:]...)
	w.buf = append(w.buf, v...)
	w.count++
	w.streamLen += int64(n + payloadLen)
	for len(w.buf) >= w.chunk {
		if err := w.flushPage(w.buf[:w.chunk]); err != nil {
			w.err = err
			return err
		}
		w.buf = append(w.buf[:0], w.buf[w.chunk:]...)
	}
	return nil
}

func (w *RecordWriter) flushPage(chunk []byte) error {
	clear(w.pageData)
	copy(w.pageData[0:8], []byte(recordPageMagicV2))
	copy(w.pageData[8:], chunk)
	pg := page.Page{ID: page.ID(w.nextPage), Data: w.pageData}
	if len(w.out) == 0 {
		w.outStart = int64(w.nextPage-1) * int64(w.p.pageSize)
	}
	start := len(w.out)
	w.out = append(w.out, make([]byte, w.p.pageSize)...)
	if err := page.EncodeInto(pg, w.p.pageSize, w.out[start:]); err != nil {
		return err
	}
	w.nextPage++
	if len(w.out) >= 256<<10 {
		return w.flushOut()
	}
	return nil
}

func (w *RecordWriter) flushOut() error {
	if len(w.out) == 0 {
		return nil
	}
	if _, err := w.p.file.WriteAt(w.out, w.outStart); err != nil {
		return err
	}
	w.out = w.out[:0]
	return nil
}

// Close flushes the final partial page, writes the header, truncates and
// syncs. It releases the pager lock taken by NewRecordWriter.
func (w *RecordWriter) Close() error {
	defer w.p.mu.Unlock()
	if w.err != nil {
		return w.err
	}
	if len(w.buf) > 0 {
		if err := w.flushPage(w.buf); err != nil {
			return err
		}
		w.buf = nil
	}
	if err := w.flushOut(); err != nil {
		return err
	}
	header := page.New(1, w.p.pageSize)
	copy(header.Data[0:8], []byte(recordHeaderMagicV2))
	binary.LittleEndian.PutUint64(header.Data[8:16], uint64(w.count))
	binary.LittleEndian.PutUint64(header.Data[16:24], uint64(w.streamLen))
	if err := page.EncodeInto(header, w.p.pageSize, w.encoded); err != nil {
		return err
	}
	if _, err := w.p.file.WriteAt(w.encoded, 0); err != nil {
		return err
	}
	pageCount := w.nextPage - 1
	if err := w.p.file.Truncate(int64(pageCount) * int64(w.p.pageSize)); err != nil {
		return err
	}
	if !w.p.opts.NoSync {
		if err := w.p.file.Sync(); err != nil {
			return err
		}
	}
	w.p.refreshCacheStampLocked()
	if w.p.opts.NoSync {
		return nil
	}
	return syncDirFromFile(w.p.path)
}
