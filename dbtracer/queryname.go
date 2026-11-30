package dbtracer

import (
	"regexp"
)

// queryNameRegex matches the comment sqlc puts in front of every generated
// query, e.g. "-- name: GetUser :one". The comment must be at the very start
// of the SQL; queries with anything before it, such as leading whitespace or
// another comment, get no sqlc metadata (no query name or command attributes).
var queryNameRegex = regexp.MustCompile(`^(?:--|/\*)\s+name:\s+(?P<name>\w+) :(?P<command>\w+)`)

type queryMetadata struct {
	name    string
	command string
}

func queryMetadataFromSQL(sql string) *queryMetadata {
	m := queryNameRegex.FindStringSubmatch(sql)
	if m == nil {
		return nil
	}

	return &queryMetadata{name: m[1], command: m[2]}
}
