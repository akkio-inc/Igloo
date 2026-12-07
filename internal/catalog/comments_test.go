package catalog

import (
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	"github.com/akkio-inc/igloo/internal/config"
	"github.com/akkio-inc/igloo/internal/icebergtest"
)

func TestSetColumnCommentCommitsOnlyChanges(t *testing.T) {
	ctx := t.Context()
	fake := icebergtest.NewCatalog(t.TempDir())
	t.Cleanup(fake.Close)
	c, err := Open(ctx, config.Config{Catalog: config.Catalog{URI: fake.URL, Warehouse: "test"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.CreateNamespace(ctx, table.Identifier{"s"}, nil); err != nil {
		t.Fatal(err)
	}
	first, second, empty := "original comment", "revised comment", ""
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Doc: first})
	if _, err := c.CreateTable(ctx, Ident("s", "events"), schema); err != nil {
		t.Fatal(err)
	}

	for _, step := range []struct {
		name    string
		comment *string
		commits int
	}{
		{"repeat the original comment", &first, 0},
		{"change the comment", &second, 1},
		{"repeat the changed comment", &second, 0},
		{"remove the comment", nil, 1},
		{"clear an empty comment", nil, 0},
		{"set an empty string", &empty, 0},
	} {
		before := fake.Metadata("s", "events").CurrentSchema().ID
		commits := fake.Commits()
		if err := c.SetColumnComment(ctx, "s", "events", "ID", step.comment); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		current := fake.Metadata("s", "events").CurrentSchema()
		if got := fake.Commits() - commits; got != step.commits {
			t.Errorf("%s: catalog applied %d commits, want %d", step.name, got, step.commits)
		}
		if (current.ID != before) != (step.commits != 0) {
			t.Errorf("%s: schema ID went from %d to %d", step.name, before, current.ID)
		}
		var want string
		if step.comment != nil {
			want = *step.comment
		}
		if field, ok := current.FindFieldByName("id"); !ok || field.Doc != want {
			t.Errorf("%s: current schema field %v, want id with comment %q", step.name, field, want)
		}
	}
}
