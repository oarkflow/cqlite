package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	cqlite "github.com/oarkflow/cqlite"
)

// passphraseEnv carries the encryption passphrase from the extension. An
// environment variable keeps it out of the process argument list.
const passphraseEnv = "CQLITE_PASSPHRASE"

// toolPayload is the JSON payload accepted by the database-tools commands.
type toolPayload struct {
	Action string    `json:"action,omitempty"` // maintenance: analyze|vacuum|checkpoint
	Path   string    `json:"path,omitempty"`   // source/destination file
	Backup string    `json:"backup,omitempty"` // restore: backup file
	Table  string    `json:"table,omitempty"`
	Column string    `json:"column,omitempty"`
	Lat    string    `json:"latColumn,omitempty"`
	Lon    string    `json:"lonColumn,omitempty"`
	Metric string    `json:"metric,omitempty"`
	Query  []float32 `json:"query,omitempty"`
	QLat   float64   `json:"queryLat,omitempty"`
	QLon   float64   `json:"queryLon,omitempty"`
	K      int       `json:"k,omitempty"`
	// GeomColumn selects polygon places: a column holding GeoJSON geometries
	// (Point, Polygon, MultiPolygon, LineString ...) instead of lat/lon columns.
	GeomColumn string `json:"geomColumn,omitempty"`
	// Mode (GeomColumn only): "nearest" (default), "within" (needs RadiusKm)
	// or "containing" (places whose geometry contains the point).
	Mode     string  `json:"mode,omitempty"`
	RadiusKm float64 `json:"radiusKm,omitempty"`
}

func decodeToolPayload(payload string) (toolPayload, error) {
	var p toolPayload
	if strings.TrimSpace(payload) == "" {
		return p, nil
	}
	err := json.Unmarshal([]byte(payload), &p)
	return p, err
}

// isToolCommand reports commands implemented in this file.
func isToolCommand(cmd string) bool {
	switch cmd {
	case "info", "integrity", "maintenance", "backup", "backupInfo", "restore",
		"exportSQL", "importSQL", "importSQLite", "vectorSearch", "geoSearch":
		return true
	}
	return false
}

// needsNoOpen lists tool commands that must run before the database is opened.
func needsNoOpen(cmd string) bool { return cmd == "backupInfo" || cmd == "restore" }

func runPreOpenTool(ctx context.Context, cmd, dbPath, payload string) (response, error) {
	p, err := decodeToolPayload(payload)
	if err != nil {
		return response{}, err
	}
	switch cmd {
	case "backupInfo":
		if p.Path == "" {
			return response{}, errors.New("missing backup path")
		}
		m, err := cqlite.BackupInfo(p.Path)
		if err != nil {
			return response{}, err
		}
		return response{OK: true, Database: dbPath, Data: m}, nil
	case "restore":
		if p.Backup == "" {
			return response{}, errors.New("missing backup path")
		}
		if err := cqlite.RestoreBackup(ctx, p.Backup, dbPath); err != nil {
			return response{}, err
		}
		return response{OK: true, Database: dbPath, Message: "Restored backup into " + dbPath}, nil
	}
	return response{}, fmt.Errorf("unknown tool: %s", cmd)
}

func runTool(ctx context.Context, database *cqlite.DB, cmd, dbPath, payload string, limit int) (response, error) {
	p, err := decodeToolPayload(payload)
	if err != nil {
		return response{}, err
	}
	switch cmd {
	case "info":
		return toolInfo(ctx, database, dbPath)
	case "integrity":
		problems, err := database.IntegrityCheck(ctx, false)
		if err != nil {
			return response{}, err
		}
		if problems == nil {
			problems = []string{}
		}
		msg := "Integrity check passed"
		if len(problems) > 0 {
			msg = fmt.Sprintf("Integrity check found %d problem(s)", len(problems))
		}
		return response{OK: true, Database: dbPath, Message: msg, Data: map[string]any{"problems": problems}}, nil
	case "maintenance":
		switch p.Action {
		case "analyze":
			err = database.Analyze(ctx)
		case "vacuum":
			err = database.Vacuum(ctx)
		case "checkpoint":
			err = database.Checkpoint(ctx)
		default:
			err = fmt.Errorf("unknown maintenance action: %q", p.Action)
		}
		if err != nil {
			return response{}, err
		}
		return response{OK: true, Database: dbPath, Message: strings.ToUpper(p.Action[:1]) + p.Action[1:] + " completed"}, nil
	case "backup":
		if p.Path == "" {
			return response{}, errors.New("missing backup destination")
		}
		if err := database.Backup(ctx, p.Path); err != nil {
			return response{}, err
		}
		m, err := cqlite.BackupInfo(p.Path)
		if err != nil {
			return response{}, err
		}
		return response{OK: true, Database: dbPath, Message: "Backup written to " + p.Path, Data: m}, nil
	case "exportSQL":
		if p.Path == "" {
			return response{}, errors.New("missing destination")
		}
		var buf bytes.Buffer
		if err := database.ExportSQL(ctx, &buf); err != nil {
			return response{}, err
		}
		if err := os.WriteFile(p.Path, buf.Bytes(), 0o644); err != nil {
			return response{}, err
		}
		return response{OK: true, Database: dbPath, Message: fmt.Sprintf("Exported %d bytes of SQL to %s", buf.Len(), p.Path)}, nil
	case "importSQL":
		f, err := os.Open(p.Path)
		if err != nil {
			return response{}, err
		}
		defer f.Close()
		if err := database.ImportSQL(ctx, f); err != nil {
			return response{}, err
		}
		return response{OK: true, Database: dbPath, Message: "Imported SQL from " + filepath.Base(p.Path)}, nil
	case "importSQLite":
		if err := database.ImportSQLiteFile(ctx, p.Path); err != nil {
			return response{}, err
		}
		return response{OK: true, Database: dbPath, Message: "Imported SQLite file " + filepath.Base(p.Path)}, nil
	case "vectorSearch":
		return toolVectorSearch(ctx, database, dbPath, p)
	case "geoSearch":
		return toolGeoSearch(ctx, database, dbPath, p)
	}
	return response{}, fmt.Errorf("unknown tool: %s", cmd)
}

type objCount struct {
	Name string `json:"name"`
	Type string `json:"type"`
	Rows int64  `json:"rows"`
}

func toolInfo(ctx context.Context, database *cqlite.DB, dbPath string) (response, error) {
	st := database.Stats()
	size, _ := database.DatabaseSize()
	var counts []objCount
	sch, err := schema(ctx, &conn{db: database}, dbPath)
	if err != nil {
		return response{}, err
	}
	for _, t := range sch.Objects {
		oc := objCount{Name: t.Name, Type: t.Type, Rows: -1}
		rows, err := database.Query(ctx, "SELECT count(*) FROM "+quoteIdent(t.Name))
		if err == nil {
			if row, ok := rows.Next(); ok && len(row) > 0 {
				if n, ok := row[0].(int64); ok {
					oc.Rows = n
				}
			}
		}
		counts = append(counts, oc)
	}
	return response{OK: true, Database: dbPath, Data: map[string]any{
		"version":        cqlite.Version,
		"sizeBytes":      size,
		"encrypted":      st.Encrypted,
		"readOnly":       st.ReadOnly,
		"tables":         st.Tables,
		"transactions":   st.Transactions,
		"checkpointedTx": st.CheckpointedTx,
		"walBytes":       st.WALBytes,
		"pageSize":       st.PageSize,
		"totalRows":      st.Rows,
		"openedAt":       st.OpenedAt,
		"objects":        counts,
	}}, nil
}

// hitRows loads the rows for hit row IDs and prepends a score column.
func hitRows(ctx context.Context, database *cqlite.DB, table, scoreName string, ids []int64, scores []float64) (response, error) {
	res := response{OK: true, Rows: [][]any{}}
	for i, id := range ids {
		rows, err := database.Query(ctx, "SELECT * FROM "+quoteIdent(table)+" WHERE rowid = ?", id)
		if err != nil {
			return response{}, err
		}
		row, ok := rows.Next()
		if !ok {
			continue
		}
		if res.Columns == nil {
			res.Columns = append([]string{scoreName}, rows.Columns...)
		}
		res.Rows = append(res.Rows, append([]any{scores[i]}, normalizeRow(row)...))
	}
	if res.Columns == nil {
		res.Columns = []string{scoreName}
	}
	return res, nil
}

func toolVectorSearch(ctx context.Context, database *cqlite.DB, dbPath string, p toolPayload) (response, error) {
	if p.Table == "" || p.Column == "" || len(p.Query) == 0 {
		return response{}, errors.New("table, column and a query vector are required")
	}
	if p.K <= 0 {
		p.K = 10
	}
	metric := p.Metric
	if metric == "" {
		metric = "cosine"
	}
	if err := database.BuildVectorIndex(ctx, "vscode_tmp", p.Table, p.Column, metric); err != nil {
		return response{}, err
	}
	hits, err := database.SearchVector("vscode_tmp", p.Query, p.K)
	if err != nil {
		return response{}, err
	}
	ids := make([]int64, len(hits))
	scores := make([]float64, len(hits))
	for i, h := range hits {
		ids[i], scores[i] = h.RowID, float64(h.Distance)
	}
	res, err := hitRows(ctx, database, p.Table, "distance", ids, scores)
	res.Database = dbPath
	res.Message = fmt.Sprintf("%d nearest rows by %s distance", len(res.Rows), metric)
	return res, err
}

func toolGeoSearch(ctx context.Context, database *cqlite.DB, dbPath string, p toolPayload) (response, error) {
	if p.GeomColumn != "" {
		return toolGeoJSONSearch(ctx, database, dbPath, p)
	}
	if p.Table == "" || p.Lat == "" || p.Lon == "" {
		return response{}, errors.New("table, latitude column and longitude column are required")
	}
	if p.K <= 0 {
		p.K = 10
	}
	if err := database.BuildGeoIndex(ctx, "vscode_tmp_geo", p.Table, p.Lat, p.Lon); err != nil {
		return response{}, err
	}
	hits, err := database.SearchGeoNearest("vscode_tmp_geo", p.QLat, p.QLon, p.K)
	if err != nil {
		return response{}, err
	}
	ids := make([]int64, len(hits))
	scores := make([]float64, len(hits))
	for i, h := range hits {
		ids[i], scores[i] = h.RowID, h.Meters/1000
	}
	res, err := hitRows(ctx, database, p.Table, "distance_km", ids, scores)
	res.Database = dbPath
	res.Message = fmt.Sprintf("%d nearest rows", len(res.Rows))
	return res, err
}

// toolGeoJSONSearch searches places stored as GeoJSON geometries, so a place
// can be a polygon (district, park, building) rather than a single point.
func toolGeoJSONSearch(ctx context.Context, database *cqlite.DB, dbPath string, p toolPayload) (response, error) {
	if p.Table == "" {
		return response{}, errors.New("table is required")
	}
	if p.K <= 0 {
		p.K = 10
	}
	if _, err := database.BuildGeoJSONIndex(ctx, "vscode_tmp_geojson", p.Table, p.GeomColumn); err != nil {
		return response{}, err
	}
	var hits []cqlite.GeoHit
	var err error
	var message string
	switch p.Mode {
	case "", "nearest":
		hits, err = database.SearchGeoJSONNearest("vscode_tmp_geojson", p.QLat, p.QLon, p.K)
		message = "nearest places (0 km = the point is inside the place)"
	case "within":
		if p.RadiusKm <= 0 {
			return response{}, errors.New("a radius in km is required for a within-radius search")
		}
		hits, err = database.SearchGeoJSONWithin("vscode_tmp_geojson", p.QLat, p.QLon, p.RadiusKm*1000)
		if len(hits) > p.K {
			hits = hits[:p.K]
		}
		message = fmt.Sprintf("places within %g km", p.RadiusKm)
	case "containing":
		var ids []int64
		ids, err = database.SearchGeoJSONContaining("vscode_tmp_geojson", p.QLat, p.QLon)
		for _, id := range ids {
			hits = append(hits, cqlite.GeoHit{RowID: id})
		}
		message = "places containing the point"
	default:
		return response{}, fmt.Errorf("unknown search mode %q", p.Mode)
	}
	if err != nil {
		return response{}, err
	}
	ids := make([]int64, len(hits))
	scores := make([]float64, len(hits))
	for i, h := range hits {
		ids[i], scores[i] = h.RowID, h.Meters/1000
	}
	res, err := hitRows(ctx, database, p.Table, "distance_km", ids, scores)
	res.Database = dbPath
	res.Message = fmt.Sprintf("%d %s", len(res.Rows), message)
	return res, err
}
