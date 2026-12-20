package cqlite

import (
	"crypto/md5"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"sync"

	"github.com/oarkflow/cqlite/internal/geo"
	"github.com/oarkflow/cqlite/internal/vector"
)

// ScalarFunc is a user-defined SQL scalar function.
type ScalarFunc func(args []any) (any, error)

var userFuncs sync.Map // map[string]ScalarFunc, lower-case name

// RegisterFunction registers a process-wide user-defined scalar SQL
// function. It can be called from any database handle in this process.
// Registering the same name replaces the previous function. Built-in
// function names take precedence.
func RegisterFunction(name string, fn ScalarFunc) {
	userFuncs.Store(strings.ToLower(name), fn)
}

// UnregisterFunction removes a user-defined function.
func UnregisterFunction(name string) {
	userFuncs.Delete(strings.ToLower(name))
}

func callUserOrModernFunc(name string, args []any) (any, bool, error) {
	if v, ok := userFuncs.Load(name); ok {
		out, err := v.(ScalarFunc)(args)
		return out, true, err
	}
	out, err := callModernFunc(name, args)
	if err != nil {
		return nil, true, err
	}
	if out == errNoModernFunc {
		return nil, false, nil
	}
	return out, true, nil
}

var errNoModernFunc = errors.New("no modern func")

// callModernFunc implements the v2 function families: UUID, exact DECIMAL,
// VECTOR distance, geo, masking and hashing. Returns errNoModernFunc as the
// value when the name is not handled here.
func callModernFunc(name string, args []any) (any, error) {
	if v, handled, err := callGeoJSONFunc(name, args); handled {
		return v, err
	}
	switch name {
	case "uuid", "gen_random_uuid", "uuid_generate_v4":
		if len(args) != 0 {
			return nil, errors.New("uuid expects 0 arguments")
		}
		return newUUIDv4()
	case "uuid_valid":
		if len(args) != 1 || args[0] == nil {
			return nil, nil
		}
		if validUUID(stringifySQL(args[0])) {
			return int64(1), nil
		}
		return int64(0), nil
	case "decimal_add", "decimal_sub", "decimal_mul", "decimal_div", "decimal_cmp":
		return fnDecimal(name, args)
	case "vector_distance_cosine", "vector_distance_l2", "vector_distance_dot",
		"vector_cosine_similarity":
		return fnVectorDistance(name, args)
	case "vector_dims", "vector_norm":
		if len(args) != 1 || args[0] == nil {
			return nil, nil
		}
		v, err := vector.Parse(stringifySQL(args[0]))
		if err != nil {
			return nil, err
		}
		if name == "vector_dims" {
			return int64(len(v)), nil
		}
		return float64(vector.Norm(v)), nil
	case "haversine_m", "geo_distance_m":
		return fnHaversine(args, 1)
	case "geo_distance_km":
		return fnHaversine(args, 0.001)
	case "geo_distance":
		return fnGeoDistance(args)
	case "mask_email":
		if len(args) != 1 || args[0] == nil {
			return nil, nil
		}
		return maskEmail(stringifySQL(args[0])), nil
	case "mask_phone":
		if len(args) != 1 || args[0] == nil {
			return nil, nil
		}
		return maskPhone(stringifySQL(args[0])), nil
	case "sha256_hex", "sha1_hex", "md5_hex":
		if len(args) != 1 || args[0] == nil {
			return nil, nil
		}
		data := []byte(stringifySQL(args[0]))
		switch name {
		case "sha256_hex":
			sum := sha256.Sum256(data)
			return hex.EncodeToString(sum[:]), nil
		case "sha1_hex":
			sum := sha1.Sum(data)
			return hex.EncodeToString(sum[:]), nil
		default:
			sum := md5.Sum(data)
			return hex.EncodeToString(sum[:]), nil
		}
	}
	return errNoModernFunc, nil
}

func newUUIDv4() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}

func validUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i, c := range s {
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
				return false
			}
		}
	}
	return true
}

// fnDecimal does exact decimal arithmetic via big.Rat; results are TEXT so
// no precision is lost (store in a DECIMAL/TEXT column).
func fnDecimal(name string, args []any) (any, error) {
	if len(args) != 2 {
		return nil, errors.New(name + " expects 2 arguments")
	}
	if args[0] == nil || args[1] == nil {
		return nil, nil
	}
	a, ok := parseDecimal(stringifySQL(args[0]))
	if !ok {
		return nil, fmt.Errorf("invalid decimal: %v", args[0])
	}
	b, ok := parseDecimal(stringifySQL(args[1]))
	if !ok {
		return nil, fmt.Errorf("invalid decimal: %v", args[1])
	}
	switch name {
	case "decimal_add":
		return formatDecimal(new(big.Rat).Add(a, b)), nil
	case "decimal_sub":
		return formatDecimal(new(big.Rat).Sub(a, b)), nil
	case "decimal_mul":
		return formatDecimal(new(big.Rat).Mul(a, b)), nil
	case "decimal_div":
		if b.Sign() == 0 {
			return nil, errors.New("decimal division by zero")
		}
		return formatDecimal(new(big.Rat).Quo(a, b)), nil
	case "decimal_cmp":
		return int64(a.Cmp(b)), nil
	}
	return nil, nil
}

func parseDecimal(s string) (*big.Rat, bool) {
	s = strings.TrimSpace(s)
	r, ok := new(big.Rat).SetString(s)
	return r, ok
}

func formatDecimal(r *big.Rat) string {
	// Exact decimal expansion when the denominator is 2^a*5^b, else 20
	// significant fractional digits trimmed.
	f := new(big.Float).SetPrec(256).SetRat(r)
	s := f.Text('f', 20)
	s = strings.TrimRight(s, "0")
	s = strings.TrimRight(s, ".")
	if s == "-0" || s == "" {
		s = "0"
	}
	return s
}

func fnVectorDistance(name string, args []any) (any, error) {
	if len(args) != 2 {
		return nil, errors.New(name + " expects 2 arguments")
	}
	if args[0] == nil || args[1] == nil {
		return nil, nil
	}
	a, err := vector.Parse(stringifySQL(args[0]))
	if err != nil {
		return nil, err
	}
	b, err := vector.Parse(stringifySQL(args[1]))
	if err != nil {
		return nil, err
	}
	var (
		f    float32
		err2 error
	)
	switch name {
	case "vector_distance_cosine":
		f, err2 = vector.CosineDistance(a, b)
	case "vector_cosine_similarity":
		f, err2 = vector.CosineSimilarity(a, b)
	case "vector_distance_l2":
		f, err2 = vector.L2Distance(a, b)
	default:
		f, err2 = vector.Dot(a, b)
	}
	if err2 != nil {
		return nil, err2
	}
	// SQL values are float64; float32 would be rejected by round() etc.
	return float64(f), nil
}

// fnGeoDistance implements geo_distance(lat1, lon1, lat2, lon2 [, unit]).
// The unit defaults to metres and is case-insensitive.
func fnGeoDistance(args []any) (any, error) {
	if len(args) != 4 && len(args) != 5 {
		return nil, errors.New("geo_distance expects 4 or 5 arguments (lat1, lon1, lat2, lon2 [, unit])")
	}
	scale := 1.0
	if len(args) == 5 {
		if args[4] == nil {
			return nil, nil
		}
		unit := strings.ToLower(strings.TrimSpace(stringifySQL(args[4])))
		meters, ok := geo.UnitMeters(unit)
		if !ok {
			return nil, fmt.Errorf("geo_distance: unknown unit %q (use m, km, mi, y/yd, ft, in, cm, mm, nmi)", unit)
		}
		scale = 1 / meters
	}
	return fnHaversine(args[:4], scale)
}

func fnHaversine(args []any, scale float64) (any, error) {
	if len(args) != 4 {
		return nil, errors.New("haversine_m expects 4 arguments (lat1, lon1, lat2, lon2)")
	}
	var coords [4]float64
	for i, a := range args {
		if a == nil {
			return nil, nil
		}
		f, ok := asFloat(a)
		if !ok {
			return nil, fmt.Errorf("haversine_m argument %d is not numeric", i+1)
		}
		coords[i] = f
	}
	d := geo.HaversineMeters(
		geo.Point{Lat: coords[0], Lon: coords[1]},
		geo.Point{Lat: coords[2], Lon: coords[3]},
	)
	return d * scale, nil
}

func maskEmail(s string) string {
	at := strings.LastIndex(s, "@")
	if at <= 0 {
		return "***"
	}
	local := s[:at]
	if len(local) <= 2 {
		return local[:1] + "***" + s[at:]
	}
	return local[:1] + "***" + local[len(local)-1:] + s[at:]
}

func maskPhone(s string) string {
	digits := 0
	for _, c := range s {
		if c >= '0' && c <= '9' {
			digits++
		}
	}
	if digits <= 4 {
		return "***"
	}
	seen := 0
	var b strings.Builder
	for _, c := range s {
		if c >= '0' && c <= '9' {
			seen++
			if seen > digits-4 {
				b.WriteRune(c)
			} else {
				b.WriteByte('*')
			}
		} else {
			b.WriteRune(c)
		}
	}
	return b.String()
}

func boolToInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}
