package kube

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/k8s/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/k8scontract"
)

func TestLoadInlineChart(t *testing.T) {
	good := chartArchive(t, "demo", "1.2.3")
	ch, digest, err := loadInlineChart(good)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if ch.Metadata.Name != "demo" || ch.Metadata.Version != "1.2.3" {
		t.Fatalf("metadata = %+v", ch.Metadata)
	}
	if len(digest) != 64 {
		t.Fatalf("digest = %q", digest)
	}
	if _, again, _ := loadInlineChart(good); again != digest {
		t.Fatal("digest must be deterministic")
	}

	cases := map[string][]byte{
		"not an archive": []byte("plain text"),
		"oversize":       bytes.Repeat([]byte{0}, k8scontract.MaxHelmChartArchiveBytes+1),
	}
	for name, archive := range cases {
		_, _, err := loadInlineChart(archive)
		var be *biz.Error
		if !errors.As(err, &be) || be.Reason != k8scontract.ReasonInvalidArgument {
			t.Fatalf("%s: err = %v, want invalid", name, err)
		}
		if strings.Contains(err.Error(), "plain text") {
			t.Fatalf("%s: error leaks archive content: %v", name, err)
		}
	}
}
