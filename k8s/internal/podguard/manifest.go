package podguard

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"strings"

	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/yaml"
)

// kindResources 守卫范围内各 Kind 对应的资源名（清单里只有 Kind，没有资源名）。
var kindResources = map[string]string{
	"pod": "pods", "replicationcontroller": "replicationcontrollers",
	"deployment": "deployments", "statefulset": "statefulsets", "daemonset": "daemonsets", "replicaset": "replicasets",
	"job": "jobs", "cronjob": "cronjobs",
}

// CheckDocument 检查清单里的一个对象：按 apiVersion + kind 判断是否在守卫范围内。kind 为 List 时逐项检查。
// 命中的字段路径前带上「Kind/名称」。
func CheckDocument(obj map[string]any) []Violation {
	apiVersion, _ := field(obj, "apiVersion").(string)
	kind, _ := field(obj, "kind").(string)
	if strings.EqualFold(kind, "List") {
		var out []Violation
		items, _ := field(obj, "items").([]any)
		for _, item := range items {
			if m, ok := item.(map[string]any); ok {
				out = append(out, CheckDocument(m)...)
			}
		}
		return out
	}
	resource, ok := kindResources[strings.ToLower(kind)]
	if !ok {
		return nil
	}
	group := ""
	if g, _, found := strings.Cut(apiVersion, "/"); found {
		group = g
	}
	hits := Check(group, resource, obj)
	name := ""
	if md, ok := field(obj, "metadata").(map[string]any); ok {
		name, _ = field(md, "name").(string)
	}
	for i := range hits {
		hits[i].Field = fmt.Sprintf("%s/%s: %s", kind, name, hits[i].Field)
	}
	return hits
}

// CheckManifest 检查一份多文档 YAML 清单（Helm 渲染结果）。某个文档解析不了返回 ErrUnverifiable。
func CheckManifest(manifest []byte) ([]Violation, error) {
	var out []Violation
	reader := utilyaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(manifest)))
	for {
		doc, err := reader.Read()
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, unverifiable("cannot read the manifest")
		}
		if len(bytes.TrimSpace(doc)) == 0 {
			continue
		}
		var obj map[string]any
		if err := yaml.Unmarshal(doc, &obj); err != nil {
			return nil, unverifiable("invalid YAML in the manifest")
		}
		if obj != nil {
			out = append(out, CheckDocument(obj)...)
		}
	}
}
