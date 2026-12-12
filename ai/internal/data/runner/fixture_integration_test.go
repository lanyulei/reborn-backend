//go:build integration

package data

import (
	"testing"

	"github.com/lanyulei/reborn/backend/ai/internal/conf"
	basedata "github.com/lanyulei/reborn/backend/ai/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx/dbtest"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
)

// newIntegrationData 真实连接池（库名须含 test，见 kit/dbx/dbtest）；各用例自己清本包的表。
func newIntegrationData(t *testing.T) *basedata.Data {
	t.Helper()
	d, cleanup, err := basedata.NewData(&conf.Data{Database: &kitconf.Database{Source: dbtest.DSN(t)}})
	if err != nil {
		t.Fatalf("NewData() error = %v", err)
	}
	t.Cleanup(cleanup)
	return d
}
