package geo

import (
	"strconv"
	"strings"
)

// unitMeters maps lower-case unit names to metres. "m" is the metre.
var unitMeters = map[string]float64{
	"m": 1, "meter": 1, "meters": 1, "metre": 1, "metres": 1,
	"km": 1000, "kilometer": 1000, "kilometers": 1000, "kilometre": 1000, "kilometres": 1000,
	"cm": 0.01, "mm": 0.001,
	"mi": 1609.344, "mile": 1609.344, "miles": 1609.344,
	"y": 0.9144, "yd": 0.9144, "yard": 0.9144, "yards": 0.9144,
	"ft": 0.3048, "foot": 0.3048, "feet": 0.3048,
	"in": 0.0254, "inch": 0.0254, "inches": 0.0254,
	"nmi": 1852, "nm": 1852, "nautical_mile": 1852, "nautical_miles": 1852,
}

// UnitMeters returns the length of one unit in metres (case-insensitive).
func UnitMeters(unit string) (float64, bool) {
	m, ok := unitMeters[strings.ToLower(strings.TrimSpace(unit))]
	return m, ok
}

// IsLiteralUnit reports whether unit may directly follow a number in SQL
// source (1km, 2.5mi). "in" is excluded because "1 IN (...)" is ordinary SQL.
func IsLiteralUnit(unit string) bool {
	switch strings.ToLower(unit) {
	case "in", "inch", "inches":
		return false
	}
	_, ok := unitMeters[strings.ToLower(unit)]
	return ok
}

// ParseDistance parses "<number><unit>" such as "5km", "2.5 mi" or "100yd"
// and returns metres. A bare number or unknown unit is not a distance.
func ParseDistance(s string) (float64, bool) {
	s = strings.TrimSpace(s)
	i := 0
	for i < len(s) && (s[i] >= '0' && s[i] <= '9' || s[i] == '.' || s[i] == '-' || s[i] == '+' ||
		((s[i] == 'e' || s[i] == 'E') && i > 0 && i+1 < len(s) && (s[i+1] >= '0' && s[i+1] <= '9' || s[i+1] == '-' || s[i+1] == '+'))) {
		i++
	}
	if i == 0 || i == len(s) {
		return 0, false
	}
	n, err := strconv.ParseFloat(s[:i], 64)
	if err != nil {
		return 0, false
	}
	m, ok := UnitMeters(s[i:])
	if !ok {
		return 0, false
	}
	return n * m, true
}
