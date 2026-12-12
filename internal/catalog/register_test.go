package catalog

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/apache/iceberg-go/table"
)

func TestRegistrationRequiresDefinitiveRejection(t *testing.T) {
	for _, status := range []int{http.StatusConflict, http.StatusBadRequest, http.StatusNotFound, http.StatusRequestTimeout, http.StatusGatewayTimeout, http.StatusInternalServerError} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					_, _ = io.WriteString(w, `{"defaults":{"prefix":"p"}}`)
					return
				}
				w.WriteHeader(status)
			}))
			defer srv.Close()
			c := &Client{uri: srv.URL, warehouse: "test"}
			_, err := c.Register(t.Context(), table.Identifier{"dev", "copy"}, "metadata.json", false)
			rejected := status == http.StatusBadRequest || status == http.StatusNotFound || status == http.StatusConflict
			if err == nil || errors.Is(err, ErrRegistrationRejected) != rejected {
				t.Fatalf("registration %d: %v", status, err)
			}
		})
	}
}
