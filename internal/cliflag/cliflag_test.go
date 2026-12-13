// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cliflag

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPasswordFile(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	if pw, err := PasswordFile(""); err != nil || pw != "" {
		t.Fatalf("no file: %q, %v", pw, err)
	}
	if pw, err := PasswordFile(write("ok", "s3cret\n")); err != nil || pw != "s3cret" {
		t.Fatalf("a password with a newline: %q, %v", pw, err)
	}
	for name, content := range map[string]string{"empty": "\n", "long": strings.Repeat("x", 81)} {
		if _, err := PasswordFile(write(name, content)); err == nil {
			t.Errorf("%s password accepted", name)
		}
	}
	if _, err := PasswordFile(filepath.Join(dir, "missing")); err == nil {
		t.Error("a missing file accepted")
	}
}
