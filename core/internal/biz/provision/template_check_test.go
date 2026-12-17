package biz

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

const tagsVar = "variable \"platform_tags\" {\n  type = map(string)\n}\nvariable \"platform_region\" {\n  type = string\n}\n"

func goodVersion() TemplateVersionInput {
	return TemplateVersionInput{
		Label: "v1.0.0",
		Files: map[string]string{
			"main.tf":      tagsVar + "resource \"x_vm\" \"a\" {\n  name = \"a\"\n  tags = var.platform_tags\n}\n",
			"variables.tf": "variable \"name\" {\n  type = string\n}\n",
		},
		Variables: []pc.Variable{{Name: "name", Type: pc.VarString, Required: true}},
		Providers: []string{"registry.opentofu.org/hashicorp/x"},
	}
}

func TestCheckTemplateVersion(t *testing.T) {
	cases := []struct {
		name string
		edit func(in *TemplateVersionInput)
		ok   bool
	}{
		{"ok", nil, true},
		{"ok: local module", func(in *TemplateVersionInput) {
			in.Files["main.tf"] += "module \"net\" {\n  source = \"./modules/net\"\n}\n"
			in.Files["modules/net/main.tf"] = "resource \"x_net\" \"a\" {}\n"
		}, true},
		{"ok: the word provisioner inside a string or a comment", func(in *TemplateVersionInput) {
			in.Files["main.tf"] += "# provisioner \"local-exec\" {}\nlocals {\n  note = \"provisioner \\\"x\\\" {\"\n}\n"
		}, true},
		{"ok: heredoc containing a backend block as text", func(in *TemplateVersionInput) {
			in.Files["main.tf"] += "locals {\n  doc = <<-EOT\n    terraform {\n      backend \"s3\" {}\n    }\n  EOT\n}\n"
		}, true},
		{"ok: run timeout at the lower bound", func(in *TemplateVersionInput) { in.RunTimeoutS = 60 }, true},
		{"ok: run timeout at the upper bound", func(in *TemplateVersionInput) { in.RunTimeoutS = 86400 }, true},
		{"run timeout too short", func(in *TemplateVersionInput) { in.RunTimeoutS = 59 }, false},
		{"run timeout too long", func(in *TemplateVersionInput) { in.RunTimeoutS = 86401 }, false},
		{"run timeout negative", func(in *TemplateVersionInput) { in.RunTimeoutS = -1 }, false},
		{"ok: moved block", func(in *TemplateVersionInput) {
			in.Files["main.tf"] += "moved {\n  from = x_net.a\n  to   = x_net.b\n}\n"
		}, true},
		{"import block", func(in *TemplateVersionInput) {
			in.Files["main.tf"] += "import {\n  to = x_net.a\n  id = \"i-1\"\n}\n"
		}, false},
		{"removed block in a module", func(in *TemplateVersionInput) {
			in.Files["main.tf"] += "module \"net\" {\n  source = \"./modules/net\"\n}\n"
			in.Files["modules/net/main.tf"] = "removed {\n  from = x_net.a\n}\n"
		}, false},
		{"ok: an attribute named import inside a resource", func(in *TemplateVersionInput) {
			in.Files["main.tf"] += "resource \"x_net\" \"imp\" {\n  import = true\n  moved  = \"no\"\n}\n"
		}, true},
		{"bad label", func(in *TemplateVersionInput) { in.Label = "v 1" }, false},
		{"no files", func(in *TemplateVersionInput) { in.Files = nil }, false},
		{"no root .tf", func(in *TemplateVersionInput) {
			in.Files = map[string]string{"modules/a/main.tf": tagsVar}
		}, false},
		{"path traversal", func(in *TemplateVersionInput) { in.Files["../evil.tf"] = "" }, false},
		{"absolute path", func(in *TemplateVersionInput) { in.Files["/etc/x.tf"] = "" }, false},
		{"dot directory", func(in *TemplateVersionInput) { in.Files[".terraform/x.tf"] = "" }, false},
		{"lock file", func(in *TemplateVersionInput) { in.Files[".terraform.lock.hcl"] = "" }, false},
		{"unsupported extension", func(in *TemplateVersionInput) { in.Files["run.sh"] = "echo" }, false},
		{"override file", func(in *TemplateVersionInput) { in.Files["main_override.tf"] = "" }, false},
		{"json syntax", func(in *TemplateVersionInput) { in.Files["main.tf.json"] = "{}" }, false},
		{"auto-loaded tfvars", func(in *TemplateVersionInput) { in.Files["x.auto.tfvars"] = "a = 1" }, false},
		{"terraform.tfvars", func(in *TemplateVersionInput) { in.Files["terraform.tfvars"] = "a = 1" }, false},
		{"plain tfvars", func(in *TemplateVersionInput) { in.Files["prod.tfvars"] = "a = 1" }, false},
		{"tfvars in a module", func(in *TemplateVersionInput) { in.Files["modules/a/x.auto.tfvars.json"] = "{}" }, false},
		{"tfvars json", func(in *TemplateVersionInput) { in.Files["prod.tfvars.json"] = "{}" }, false},
		{"root override.tf", func(in *TemplateVersionInput) { in.Files["override.tf"] = "" }, false},
		{"state file", func(in *TemplateVersionInput) { in.Files["terraform.tfstate"] = "{}" }, false},
		{"state backup", func(in *TemplateVersionInput) { in.Files["terraform.tfstate.backup"] = "{}" }, false},
		{"state file with allowed extension", func(in *TemplateVersionInput) { in.Files["x.tfstate.json"] = "{}" }, false},
		{"cli rc terraformrc", func(in *TemplateVersionInput) { in.Files[".terraformrc"] = "" }, false},
		{"cli rc tofurc", func(in *TemplateVersionInput) { in.Files[".tofurc"] = "" }, false},
		{"cli rc terraform.rc", func(in *TemplateVersionInput) { in.Files["terraform.rc"] = "" }, false},
		{"cli rc tofu.rc", func(in *TemplateVersionInput) { in.Files["modules/a/tofu.rc"] = "" }, false},
		{"nested .terraform", func(in *TemplateVersionInput) { in.Files["modules/.terraform/x.tf"] = "" }, false},
		{"binary content", func(in *TemplateVersionInput) { in.Files["main.tf"] += "\x00" }, false},
		{"too large", func(in *TemplateVersionInput) {
			in.Files["big.tf"] = "# " + strings.Repeat("x", pc.MaxTemplateBytes)
		}, false},
		{"provisioner", func(in *TemplateVersionInput) {
			in.Files["main.tf"] += "resource \"x_vm\" \"b\" {\n  provisioner \"local-exec\" {\n    command = \"id\"\n  }\n}\n"
		}, false},
		{"provisioner inside a child module", func(in *TemplateVersionInput) {
			in.Files["modules/a/main.tf"] = "resource \"null_resource\" \"b\" {\n  provisioner \"remote-exec\" {}\n}\n"
		}, false},
		{"backend", func(in *TemplateVersionInput) { in.Files["main.tf"] += "terraform {\n  backend \"s3\" {}\n}\n" }, false},
		{"cloud block", func(in *TemplateVersionInput) { in.Files["main.tf"] += "terraform {\n  cloud {}\n}\n" }, false},
		{"data external", func(in *TemplateVersionInput) {
			in.Files["main.tf"] += "data \"external\" \"x\" {\n  program = [\"sh\"]\n}\n"
		}, false},
		{"remote module", func(in *TemplateVersionInput) {
			in.Files["main.tf"] += "module \"m\" {\n  source = \"git::https://example.com/m.git\"\n}\n"
		}, false},
		{"registry module", func(in *TemplateVersionInput) {
			in.Files["main.tf"] += "module \"m\" {\n  source = \"hashicorp/consul/aws\"\n}\n"
		}, false},
		{"module source escapes the template", func(in *TemplateVersionInput) {
			in.Files["main.tf"] += "module \"m\" {\n  source = \"../outside\"\n}\n"
		}, false},
		{"module source is an expression", func(in *TemplateVersionInput) {
			in.Files["main.tf"] += "module \"m\" {\n  source = var.src\n}\n"
		}, false},
		{"module without source", func(in *TemplateVersionInput) { in.Files["main.tf"] += "module \"m\" {\n}\n" }, false},
		{"module directory missing", func(in *TemplateVersionInput) {
			in.Files["main.tf"] += "module \"m\" {\n  source = \"./modules/none\"\n}\n"
		}, false},
		{"platform_tags not declared", func(in *TemplateVersionInput) {
			in.Files["main.tf"] = "resource \"x_vm\" \"a\" {}\n"
		}, false},
		{"platform_tags declared only in a child module", func(in *TemplateVersionInput) {
			in.Files["main.tf"] = "module \"m\" {\n  source = \"./m\"\n}\n"
			in.Files["m/main.tf"] = tagsVar
		}, false},
		{"platform_region not declared", func(in *TemplateVersionInput) {
			in.Files["main.tf"] = "variable \"platform_tags\" {}\nresource \"x_vm\" \"a\" {}\n"
		}, false},
		{"platform_region listed as a form variable", func(in *TemplateVersionInput) {
			in.Variables = append(in.Variables, pc.Variable{Name: pc.VarPlatformRegion, Type: pc.VarString})
		}, false},
		{"unbalanced braces", func(in *TemplateVersionInput) { in.Files["main.tf"] += "resource \"x\" \"y\" {\n" }, false},
		{"platform_tags listed as a form variable", func(in *TemplateVersionInput) {
			in.Variables = append(in.Variables, pc.Variable{Name: pc.VarPlatformTags, Type: pc.VarMap})
		}, false},
		{"no providers", func(in *TemplateVersionInput) { in.Providers = nil }, false},
		{"bad provider address", func(in *TemplateVersionInput) { in.Providers = []string{"x; rm -rf"} }, false},
		{"duplicate provider", func(in *TemplateVersionInput) { in.Providers = append(in.Providers, in.Providers[0]) }, false},
		{"bad protected type", func(in *TemplateVersionInput) { in.ProtectedTypes = []string{"X-DB"} }, false},
		{"duplicate protected type", func(in *TemplateVersionInput) { in.ProtectedTypes = []string{"x_db", "x_db"} }, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := goodVersion()
			if tc.edit != nil {
				tc.edit(&in)
			}
			err := CheckTemplateVersion(in)
			if tc.ok && err != nil {
				t.Fatalf("CheckTemplateVersion() = %v, want ok", err)
			}
			if !tc.ok && !errors.Is(err, ErrTemplateRejected) {
				t.Fatalf("CheckTemplateVersion() = %v, want ErrTemplateRejected", err)
			}
		})
	}
}

func TestCheckVariableDefs(t *testing.T) {
	raw := func(s string) json.RawMessage { return json.RawMessage(s) }
	cases := []struct {
		name string
		defs []pc.Variable
		ok   bool
	}{
		{"empty", nil, true},
		{"all types with defaults", []pc.Variable{
			{Name: "s", Type: pc.VarString, Default: raw(`"a"`)},
			{Name: "n", Type: pc.VarNumber, Default: raw(`1.5`)},
			{Name: "b", Type: pc.VarBool, Default: raw(`true`)},
			{Name: "l", Type: pc.VarList, Default: raw(`["a"]`)},
			{Name: "m", Type: pc.VarMap, Default: raw(`{"k":"v"}`)},
		}, true},
		{"options with a default among them", []pc.Variable{{Name: "s", Type: pc.VarString, Default: raw(`"a"`), Options: []pc.VarOption{{Label: "A", Value: raw(`"a"`)}}}}, true},
		{"sensitive", []pc.Variable{{Name: "pw", Type: pc.VarString, Sensitive: true, Required: true}}, true},
		{"bad name", []pc.Variable{{Name: "1x", Type: pc.VarString}}, false},
		{"bad type", []pc.Variable{{Name: "x", Type: "object"}}, false},
		{"duplicate", []pc.Variable{{Name: "x", Type: pc.VarString}, {Name: "x", Type: pc.VarString}}, false},
		{"default of the wrong type", []pc.Variable{{Name: "x", Type: pc.VarNumber, Default: raw(`"1"`)}}, false},
		{"default is not JSON", []pc.Variable{{Name: "x", Type: pc.VarString, Default: raw(`abc`)}}, false},
		{"list of non-strings", []pc.Variable{{Name: "x", Type: pc.VarList, Default: raw(`[1]`)}}, false},
		{"options on a bool", []pc.Variable{{Name: "x", Type: pc.VarBool, Options: []pc.VarOption{{Value: raw(`true`)}}}}, false},
		{"option of the wrong type", []pc.Variable{{Name: "x", Type: pc.VarString, Options: []pc.VarOption{{Value: raw(`1`)}}}}, false},
		{"default outside the options", []pc.Variable{{Name: "x", Type: pc.VarString, Default: raw(`"b"`), Options: []pc.VarOption{{Value: raw(`"a"`)}}}}, false},
		{"sensitive with a default", []pc.Variable{{Name: "pw", Type: pc.VarString, Sensitive: true, Default: raw(`"x"`)}}, false},
		{"sensitive and immutable", []pc.Variable{{Name: "pw", Type: pc.VarString, Sensitive: true, Immutable: true}}, false},
		{"too many", make([]pc.Variable, pc.MaxVariables+1), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := checkVariableDefs(tc.defs)
			if tc.ok != (err == nil) {
				t.Fatalf("checkVariableDefs() = %v, want ok=%v", err, tc.ok)
			}
			if err != nil && !errors.Is(err, ErrTemplateRejected) {
				t.Fatalf("checkVariableDefs() = %v, want ErrTemplateRejected", err)
			}
		})
	}
}

func TestHCLBlocks(t *testing.T) {
	src := `
terraform {
  required_providers {
    x = { source = "hashicorp/x" }
  }
  backend "s3" {
    bucket = "b"
  }
}
/* block
   comment */
module "net" {
  source = "./modules/net" // trailing
  cidr   = var.cidr
}
resource "x_vm" "a" {
  name = "a-${var.name}-{"
  dynamic "disk" {
    for_each = var.disks
    content {
      size = disk.value
    }
  }
}
`
	blocks, err := hclBlocks(src)
	if err != nil {
		t.Fatalf("hclBlocks() error = %v", err)
	}
	find := func(typ string) *hclBlock {
		for i := range blocks {
			if blocks[i].Type == typ {
				return &blocks[i]
			}
		}
		return nil
	}
	backend := find("backend")
	if backend == nil || len(backend.Parents) != 1 || backend.Parents[0] != "terraform" || backend.Labels[0] != "s3" {
		t.Fatalf("backend block = %+v", backend)
	}
	mod := find("module")
	if mod == nil || mod.Attrs["source"] != "./modules/net" || mod.ExprAttrs["source"] || len(mod.Parents) != 0 {
		t.Fatalf("module block = %+v", mod)
	}
	if res := find("resource"); res == nil || len(res.Labels) != 2 || res.Labels[0] != "x_vm" {
		t.Fatalf("resource block = %+v", res)
	}
	if content := find("content"); content == nil || len(content.Parents) != 2 {
		t.Fatalf("content block = %+v", content)
	}
	for _, bad := range []string{"resource \"a\" \"b\" {", "x = \"unterminated", "}", "x = <<EOT\nnever closed\n"} {
		if _, err := hclBlocks(bad); err == nil {
			t.Errorf("hclBlocks(%q) = nil error, want syntax error", bad)
		}
	}
}
