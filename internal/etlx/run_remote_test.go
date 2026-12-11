package etlxlib

import (
	"encoding/json"
	"testing"

	"github.com/opentofu/tofu-exec/tfexec"
)

func TestTerraformStringOutput(t *testing.T) {
	outputs := map[string]tfexec.OutputMeta{
		"public_ip": {Value: json.RawMessage(`"203.0.113.10"`)},
	}

	got, err := terraformStringOutput(outputs, "public_ip")
	if err != nil {
		t.Fatalf("terraformStringOutput() error = %v", err)
	}
	if got != "203.0.113.10" {
		t.Fatalf("terraformStringOutput() = %q, want %q", got, "203.0.113.10")
	}

	if _, err := terraformStringOutput(outputs, "ssh_user"); err == nil {
		t.Fatal("terraformStringOutput() expected an error for a missing output")
	}

	outputs["ssh_user"] = tfexec.OutputMeta{Value: json.RawMessage(`22`)}
	if _, err := terraformStringOutput(outputs, "ssh_user"); err == nil {
		t.Fatal("terraformStringOutput() expected an error for a non-string output")
	}
}

func TestParseTerraformCodeFenceName(t *testing.T) {
	etlx := &ETLX{}
	markdown := `# REMOTE_EXEC
` + "```yaml\n" + `name: RemoteExec
runs_as: REMOTE_EXEC
` + "```\n\n" + `## SERVER1
` + "```yaml\n" + `name: SERVER1
host_from_iac_conf: terraform_config
` + "```\n\n" + "```terraform terraform_config\n" + `output "ssh_user" {
  value = "ubuntu"
}
` + "```\n"

	if err := etlx.ConfigFromMDText(markdown); err != nil {
		t.Fatalf("ConfigFromMDText() error = %v", err)
	}
	remoteSection := etlx.Config["REMOTE_EXEC"].(map[string]any)
	server := remoteSection["SERVER1"].(map[string]any)
	if got := server["terraform_config"]; got != "output \"ssh_user\" {\n  value = \"ubuntu\"\n}\n" {
		t.Fatalf("terraform_config = %#v", got)
	}
}
