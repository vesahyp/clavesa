package segments

// Event property filters (ADR-038): an event condition or an event step
// of a sequence carries "where" filters, a list of {key, op, values}, all
// of which an event must pass. The stored form names no engine: the
// evaluator here tests them in memory, and PropFilterSQL gives the
// Trino/Athena form a later SQL path binds.

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
)

// PropFilter is one "where" filter on an event's properties.
//
//	is            the value is one of values
//	is_not        the value is none of values, or the key is not set
//	contains      the value contains one of values
//	not_contains  the value contains none of values, or the key is not set
//	starts_with   the value starts with one of values
//	matches       the value matches the regular expression values[0]
//	set           the key is set (no values)
//	not_set       the key is not set (no values)
type PropFilter struct {
	Key    string   `json:"key"`
	Op     string   `json:"op"`
	Values []string `json:"values,omitempty"`
	// re is the "matches" pattern, compiled once per request by
	// compileRequest.
	re *regexp.Regexp
}

// PropOps are the operators of a PropFilter, in the order the page offers them.
var PropOps = []string{"is", "is_not", "contains", "not_contains", "starts_with", "matches", "set", "not_set"}

// MaxPropFilters caps the filters of one condition or step.
const MaxPropFilters = 5

// maxRegexLen caps a "matches" pattern.
const maxRegexLen = 100

// MaxRegexFilters caps the "matches" filters of one request: each one
// runs on every event in every count.
const MaxRegexFilters = 1

func (f PropFilter) validate() error {
	if f.Key == "" {
		return fmt.Errorf("a property filter needs a key")
	}
	if len(f.Key) > MaxValueLen {
		return fmt.Errorf("a property key is longer than %d characters", MaxValueLen)
	}
	if len(f.Values) > MaxValues {
		return fmt.Errorf("at most %d values", MaxValues)
	}
	for _, v := range f.Values {
		if len(v) > MaxValueLen {
			return fmt.Errorf("a value is longer than %d characters", MaxValueLen)
		}
	}
	switch f.Op {
	case "set", "not_set":
		if len(f.Values) > 0 {
			return fmt.Errorf("%s takes no value", f.Op)
		}
	case "is", "is_not", "contains", "not_contains", "starts_with":
		if len(f.Values) == 0 {
			return fmt.Errorf("%s %s needs a value", f.Key, f.Op)
		}
	case "matches":
		if len(f.Values) != 1 {
			return fmt.Errorf("matches takes one regular expression")
		}
		if len(f.Values[0]) > maxRegexLen {
			return fmt.Errorf("a regular expression is longer than %d characters", maxRegexLen)
		}
		if _, err := regexp.Compile(f.Values[0]); err != nil {
			return fmt.Errorf("the regular expression %q: %v", f.Values[0], err)
		}
	default:
		return fmt.Errorf("property operator %q: use %s", f.Op, strings.Join(PropOps, ", "))
	}
	return nil
}

// validateProps checks the filters of a condition or a step, legacy
// prop + values included.
func validateProps(legacy string, values []string, props []PropFilter) error {
	if legacy != "" && len(values) == 0 {
		return fmt.Errorf("a property filter needs a value")
	}
	if legacy == "" && len(values) > 0 {
		return fmt.Errorf("values without a property: set prop")
	}
	if len(props)+boolInt(legacy != "") > MaxPropFilters {
		return fmt.Errorf("at most %d property filters on one step", MaxPropFilters)
	}
	for _, f := range props {
		if err := f.validate(); err != nil {
			return err
		}
	}
	return nil
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// filtersOf is the filters of a condition or step: props, and the
// legacy single prop + values (is one of) of segments saved before them.
func filtersOf(legacy string, values []string, props []PropFilter) []PropFilter {
	if legacy == "" {
		return props
	}
	return append([]PropFilter{{Key: legacy, Op: "is", Values: values}}, props...)
}

// propsPass reports whether properties p pass every filter.
func propsPass(fs []PropFilter, p map[string]string) bool {
	for _, f := range fs {
		if !f.pass(p) {
			return false
		}
	}
	return true
}

func (f PropFilter) pass(p map[string]string) bool {
	v, ok := p[f.Key]
	switch f.Op {
	case "set":
		return ok
	case "not_set":
		return !ok
	case "is":
		return ok && contains(f.Values, v)
	case "is_not":
		return !ok || !contains(f.Values, v)
	case "contains":
		return ok && anyValue(f.Values, func(x string) bool { return strings.Contains(v, x) })
	case "not_contains":
		return !ok || !anyValue(f.Values, func(x string) bool { return strings.Contains(v, x) })
	case "starts_with":
		return ok && anyValue(f.Values, func(x string) bool { return strings.HasPrefix(v, x) })
	case "matches":
		re := f.re
		if re == nil {
			// A filter that did not come through compileRequest (a test
			// calling pass): compile it here.
			re, _ = regexp.Compile(f.Values[0])
		}
		return ok && re != nil && re.MatchString(v)
	}
	return false
}

func anyValue(list []string, f func(string) bool) bool {
	for _, x := range list {
		if f(x) {
			return true
		}
	}
	return false
}

// compileRequest gives the request's "matches" filters their compiled
// pattern, once per request. It copies every filter list it changes, so
// the caller's request stays as it was.
func compileRequest(req EventRequest) EventRequest {
	compile := func(fs []PropFilter) []PropFilter {
		var out []PropFilter
		for i, f := range fs {
			if f.Op != "matches" || len(f.Values) != 1 {
				continue
			}
			if out == nil {
				out = append([]PropFilter(nil), fs...)
			}
			out[i].re, _ = regexp.Compile(f.Values[0])
		}
		if out == nil {
			return fs
		}
		return out
	}
	segs := make([]EventSegment, len(req.Segments))
	for i, s := range req.Segments {
		conds := make([]EventCondition, len(s.Conditions))
		for j, c := range s.Conditions {
			c.Props = compile(c.Props)
			if len(c.Steps) > 0 {
				steps := make([]SeqStep, len(c.Steps))
				for k, st := range c.Steps {
					st.Props = compile(st.Props)
					steps[k] = st
				}
				c.Steps = steps
			}
			conds[j] = c
		}
		s.Conditions = conds
		segs[i] = s
	}
	req.Segments = segs
	return req
}

// regexFilters counts the request's "matches" filters.
func regexFilters(req EventRequest) int {
	n := 0
	count := func(fs []PropFilter) {
		for _, f := range fs {
			if f.Op == "matches" {
				n++
			}
		}
	}
	for _, s := range req.Segments {
		for _, c := range s.Conditions {
			count(c.Props)
			for _, st := range c.Steps {
				count(st.Props)
			}
		}
	}
	return n
}

// propsKey names filters for comparing candidates.
func propsKey(fs []PropFilter) string {
	parts := make([]string, 0, len(fs))
	for _, f := range fs {
		vs := append([]string{}, f.Values...)
		sort.Strings(vs)
		parts = append(parts, f.Key+"\x01"+f.Op+"\x01"+strings.Join(vs, "\x02"))
	}
	sort.Strings(parts)
	return strings.Join(parts, "\x03")
}

// PropFilterSQL is the Trino/Athena form of a filter over a
// map<varchar,varchar> column q: a predicate with positional ? and the
// values to bind, in order. LIKE patterns escape %, _ and \ with
// ESCAPE '\'. No value is ever written into the SQL text.
//
// q is written into the SQL text as is, so it must stay a constant of
// the caller (the mapped props column from the mapping, never a value
// from a request). A caller that ever takes it from input must check it
// against the table's columns first. See ADR-038, "Rules for the Athena
// translator".
func PropFilterSQL(f PropFilter, q string) (string, []any) {
	el := "element_at(" + q + ", ?)"
	key := []any{f.Key}
	list := func() (string, []any) {
		marks := make([]string, len(f.Values))
		args := []any{}
		for i, v := range f.Values {
			marks[i] = "?"
			args = append(args, v)
		}
		return strings.Join(marks, ", "), args
	}
	likes := func(prefix bool) (string, []any) {
		parts := make([]string, len(f.Values))
		args := []any{}
		for i, v := range f.Values {
			parts[i] = el + " LIKE ? ESCAPE '\\'"
			pat := likeEscape(v) + "%"
			if !prefix {
				pat = "%" + pat
			}
			args = append(args, f.Key, pat)
		}
		return "(" + strings.Join(parts, " OR ") + ")", args
	}
	switch f.Op {
	case "is":
		m, a := list()
		return el + " IN (" + m + ")", append(key, a...)
	case "is_not":
		m, a := list()
		return "(" + el + " IS NULL OR " + el + " NOT IN (" + m + "))", append(append(key, key...), a...)
	case "contains":
		return likes(false)
	case "not_contains":
		s, a := likes(false)
		return "(" + el + " IS NULL OR NOT " + s + ")", append(key, a...)
	case "starts_with":
		return likes(true)
	case "matches":
		return "regexp_like(" + el + ", ?)", []any{f.Key, f.Values[0]}
	case "set":
		return el + " IS NOT NULL", key
	case "not_set":
		return el + " IS NULL", key
	}
	return "", nil
}

// likeEscape escapes the LIKE wildcards of v for ESCAPE '\'.
func likeEscape(v string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(v)
}
