package s3api

import (
	"encoding/xml"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/oarkflow/cqlite/objectstore"
)

type retentionXML struct {
	XMLName         xml.Name `xml:"Retention"`
	Mode            string   `xml:"Mode,omitempty"`
	RetainUntilDate string   `xml:"RetainUntilDate,omitempty"`
}

type legalHoldXML struct {
	XMLName xml.Name `xml:"LegalHold"`
	Status  string   `xml:"Status"`
}

type lockConfigXML struct {
	XMLName           xml.Name `xml:"ObjectLockConfiguration"`
	ObjectLockEnabled string   `xml:"ObjectLockEnabled,omitempty"`
	Rule              *struct {
		DefaultRetention struct {
			Mode  string `xml:"Mode"`
			Days  int    `xml:"Days,omitempty"`
			Years int    `xml:"Years,omitempty"`
		} `xml:"DefaultRetention"`
	} `xml:"Rule,omitempty"`
}

func bypassRequested(r *http.Request) bool {
	return strings.EqualFold(r.Header.Get("x-amz-bypass-governance-retention"), "true")
}

// extraPermissions are what a request needs beyond its own action.
func extraPermissions(r *http.Request, bucket, key string) [][2]string {
	var need [][2]string
	if src := copySource(r); src != "" {
		need = append(need, [2]string{"s3:GetObject", src})
	}
	if bypassRequested(r) {
		need = append(need, [2]string{"s3:BypassGovernanceRetention", objectARN(bucket, key)})
	}
	if r.Header.Get("x-amz-object-lock-mode") != "" {
		need = append(need, [2]string{"s3:PutObjectRetention", objectARN(bucket, key)})
	}
	if r.Header.Get("x-amz-object-lock-legal-hold") != "" {
		need = append(need, [2]string{"s3:PutObjectLegalHold", objectARN(bucket, key)})
	}
	return need
}

func readXML(r *http.Request, into any) error {
	body, _ := bodyReader(r)
	raw, err := io.ReadAll(io.LimitReader(body, 64<<10))
	if err != nil || xml.Unmarshal(raw, into) != nil {
		return errf(400, "MalformedXML", "the XML could not be read")
	}
	return nil
}

func parseUntil(s string) (time.Time, error) {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, errf(400, "InvalidArgument", "the retain-until date must be RFC 3339")
	}
	return t, nil
}

func (h *handler) retentionOp(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	ctx, version := r.Context(), r.URL.Query().Get("versionId")
	switch r.Method {
	case http.MethodGet:
		l, err := h.cfg.Store.ObjectLockOf(ctx, bucket, key, version)
		if err != nil {
			return mapStoreErr(err)
		}
		if l.Mode == "" {
			return errf(404, "NoSuchObjectLockConfiguration", "the object has no retention")
		}
		writeXML(w, 200, retentionXML{Mode: l.Mode, RetainUntilDate: l.Until.UTC().Format(time.RFC3339)})
		return nil
	case http.MethodPut:
		var in retentionXML
		if err := readXML(r, &in); err != nil {
			return err
		}
		var until time.Time
		if in.Mode != "" {
			var err error
			if until, err = parseUntil(in.RetainUntilDate); err != nil {
				return err
			}
		}
		if err := h.cfg.Store.SetRetention(ctx, bucket, key, version, in.Mode, until, bypassRequested(r)); err != nil {
			return mapStoreErr(err)
		}
		w.WriteHeader(200)
		return nil
	}
	return errMethodNotImpl
}

func (h *handler) legalHoldOp(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	ctx, version := r.Context(), r.URL.Query().Get("versionId")
	switch r.Method {
	case http.MethodGet:
		l, err := h.cfg.Store.ObjectLockOf(ctx, bucket, key, version)
		if err != nil {
			return mapStoreErr(err)
		}
		status := "OFF"
		if l.LegalHold {
			status = "ON"
		}
		writeXML(w, 200, legalHoldXML{Status: status})
		return nil
	case http.MethodPut:
		var in legalHoldXML
		if err := readXML(r, &in); err != nil {
			return err
		}
		if in.Status != "ON" && in.Status != "OFF" {
			return errf(400, "MalformedXML", "status must be ON or OFF")
		}
		if err := h.cfg.Store.SetLegalHold(ctx, bucket, key, version, in.Status == "ON"); err != nil {
			return mapStoreErr(err)
		}
		w.WriteHeader(200)
		return nil
	}
	return errMethodNotImpl
}

func (h *handler) lockConfigOp(w http.ResponseWriter, r *http.Request, bucket string) error {
	ctx := r.Context()
	switch r.Method {
	case http.MethodGet:
		d, err := h.cfg.Store.DefaultRetentionOf(ctx, bucket)
		if err != nil {
			return mapStoreErr(err)
		}
		out := lockConfigXML{ObjectLockEnabled: "Enabled"}
		if d.Mode != "" {
			out.Rule = new(struct {
				DefaultRetention struct {
					Mode  string `xml:"Mode"`
					Days  int    `xml:"Days,omitempty"`
					Years int    `xml:"Years,omitempty"`
				} `xml:"DefaultRetention"`
			})
			out.Rule.DefaultRetention.Mode = d.Mode
			out.Rule.DefaultRetention.Days = int(d.For / (24 * time.Hour))
		}
		writeXML(w, 200, out)
		return nil
	case http.MethodPut:
		var in lockConfigXML
		if err := readXML(r, &in); err != nil {
			return err
		}
		mode, keep := "", time.Duration(0)
		if in.Rule != nil {
			d := in.Rule.DefaultRetention
			days := d.Days + 365*d.Years
			if days <= 0 || days > 100*365 || d.Days != 0 && d.Years != 0 {
				return errf(400, "InvalidArgument", "give either Days or Years, up to 100 years")
			}
			mode, keep = d.Mode, time.Duration(days)*24*time.Hour
		}
		if err := h.cfg.Store.SetDefaultRetention(ctx, bucket, mode, keep); err != nil {
			return mapStoreErr(err)
		}
		w.WriteHeader(200)
		return nil
	}
	return errMethodNotImpl
}

// lockHeaders applies the object-lock headers of an upload to the new version.
// They are checked before the upload, so a bad one stores nothing.
func lockHeaders(r *http.Request) (apply func(store *objectstore.Store, o objectstore.Object) error, err error) {
	mode := r.Header.Get("x-amz-object-lock-mode")
	hold := r.Header.Get("x-amz-object-lock-legal-hold")
	var until time.Time
	if mode != "" {
		if until, err = parseUntil(r.Header.Get("x-amz-object-lock-retain-until-date")); err != nil {
			return nil, err
		}
		if mode != objectstore.Governance && mode != objectstore.Compliance || !until.After(time.Now()) {
			return nil, errf(400, "InvalidArgument", "bad object lock mode or date")
		}
	}
	if hold != "" && hold != "ON" && hold != "OFF" {
		return nil, errf(400, "InvalidArgument", "legal hold must be ON or OFF")
	}
	return func(store *objectstore.Store, o objectstore.Object) error {
		ctx := r.Context()
		if hold == "ON" {
			if err := store.SetLegalHold(ctx, o.Bucket, o.Key, o.VersionID, true); err != nil {
				return err
			}
		}
		if mode != "" {
			return store.SetRetention(ctx, o.Bucket, o.Key, o.VersionID, mode, until, false)
		}
		return nil
	}, nil
}
