package sharing

import (
	"context"
	"slices"
	"sync"
	"time"
)

// consumerStore is the part of Store needed by a sharing consumer.
type consumerStore interface {
	PutProvider(context.Context, Provider, []byte, bool) error
	DropProvider(context.Context, string) error
	Providers(context.Context) ([]Provider, [][]byte, error)
	CreateExternalTable(context.Context, ExternalTable) error
	DropExternalTable(context.Context, string, string) error
	ExternalTables(context.Context) ([]ExternalTable, error)
}

// memoryConsumerStore keeps the same provider revisions and sealed tokens
// as Store for consumers without a metadata database.
type memoryConsumerStore struct {
	mu        sync.Mutex
	providers []Provider
	tokens    [][]byte
	tables    []ExternalTable
}

func (s *memoryConsumerStore) PutProvider(_ context.Context, p Provider, token []byte, replace bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	p.Token = ""
	for i, old := range s.providers {
		if old.Name == p.Name {
			if !replace {
				return ErrExists
			}
			p.CreatedAt, p.CreatedBy, p.Revision = old.CreatedAt, old.CreatedBy, old.Revision+1
			s.providers[i], s.tokens[i] = p, slices.Clone(token)
			return nil
		}
	}
	p.CreatedAt, p.Revision = time.Now(), 1
	s.providers = append(s.providers, p)
	s.tokens = append(s.tokens, slices.Clone(token))
	return nil
}
func (s *memoryConsumerStore) Providers(context.Context) ([]Provider, [][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tokens := make([][]byte, len(s.tokens))
	for i, t := range s.tokens {
		tokens[i] = slices.Clone(t)
	}
	return slices.Clone(s.providers), tokens, nil
}
func (s *memoryConsumerStore) DropProvider(_ context.Context, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, d := range s.tables {
		if d.Provider == name {
			return ErrInUse
		}
	}
	for i, p := range s.providers {
		if p.Name == name {
			s.providers = slices.Delete(s.providers, i, i+1)
			s.tokens = slices.Delete(s.tokens, i, i+1)
			return nil
		}
	}
	return ErrNotFound
}
func (s *memoryConsumerStore) CreateExternalTable(_ context.Context, d ExternalTable) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, other := range s.tables {
		if tableKey(other.Schema, other.Name) == tableKey(d.Schema, d.Name) {
			return ErrExists
		}
	}
	for _, p := range s.providers {
		if p.Name == d.Provider {
			d.CreatedAt = time.Now()
			s.tables = append(s.tables, d)
			return nil
		}
	}
	return ErrNotFound
}
func (s *memoryConsumerStore) DropExternalTable(_ context.Context, schema, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, d := range s.tables {
		if tableKey(schema, name) == tableKey(d.Schema, d.Name) {
			s.tables = slices.Delete(s.tables, i, i+1)
			return nil
		}
	}
	return ErrNotFound
}
func (s *memoryConsumerStore) ExternalTables(context.Context) ([]ExternalTable, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.tables), nil
}
