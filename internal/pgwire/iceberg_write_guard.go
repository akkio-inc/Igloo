package pgwire

import (
	"context"
	"strings"

	"github.com/akkio-inc/igloo/internal/auth"
	"github.com/akkio-inc/igloo/internal/cleanroom"
)

// ProtectedWriteFor reports whether the catalog schema or table must not be
// created, altered, written or dropped by user outside Igloo's SQL: anything
// ProtectedFor refuses, Igloo's own internal schemas (igloo_domains,
// igloo_bitmaps, igloo_refresh), clean rooms' result schema (clean_rooms), and
// any table whose clean-room confinement does not admit user for writes (such
// as a clean-room result table, which only policy.RoomUser may write, or a
// dataset confined to another party).
func (s *Server) ProtectedWriteFor(ctx context.Context, user auth.User, schema, table string) (bool, error) {
	if isIglooSchema(schema) || strings.EqualFold(schema, cleanroom.ResultSchema) {
		return true, nil
	}
	protected, err := s.ProtectedFor(ctx, user, schema, table)
	if err != nil || protected {
		return protected, err
	}
	if table == "" {
		return false, nil
	}
	snap, err := s.gov.current(ctx)
	if err != nil {
		return true, err
	}
	r := snap.Rules(schema, table)
	if r == nil || len(r.Confined) == 0 {
		return false, nil
	}
	privs, err := s.grants.UserPrivileges(ctx, user.Name)
	if err != nil {
		return true, err
	}
	return !mayWrite(r, user.Name, append(privs.Roles, string(user.Role))), nil
}
