package server

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/proxy"
	"github.com/tsukisic/capgate/internal/route"
	"github.com/tsukisic/capgate/internal/upstreamslots"
)

func TestResponsesUnsupportedHTTP(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	router := New(log, func(context.Context) error { return nil })
	mountTestV1(router, NewV1(log, route.New(config.Config{}), proxy.New(upstreamslots.New(nil)), ledger.New(pgtest.Open(t))))
	for _, raw := range []string{`{"model":"m","input":"hi","previous_response_id":"r"}`, `{"model":"m","input":"hi","tools":[{"type":"web_search"}]}`, `{"model":"m","input":"hi","tools":[{"type":"file_search"}]}`} {
		writer := httptest.NewRecorder()
		router.ServeHTTP(writer, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(raw)))
		if writer.Code != 400 || !strings.Contains(writer.Body.String(), `"code":"unsupported_feature"`) {
			t.Fatalf("%d %s", writer.Code, writer.Body.String())
		}
	}
}
