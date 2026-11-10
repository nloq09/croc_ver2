package cli

import (
	"context"
	"strings"
	"testing"
)

func TestMultiFlagValidation(t *testing.T) {
	for _, test := range []struct {
		args []string
		want string
	}{
		{[]string{"--client-relay=false", "send", "--mesh", "file"}, "requires explicit --relay"},
		{[]string{"--relay", "127.0.0.1:1", "send", "--mesh", "--multi=false", "file"}, "cannot explicitly disable"},
		{[]string{"--relay", "127.0.0.1:1", "send", "--mesh", "--multi-resume=false", "file"}, "cannot explicitly disable"},
		{[]string{"--relay", "127.0.0.1:1", "send", "--mesh", "--store", "file"}, "cannot be combined"},
		{[]string{"--client-relay=false", "send", "--multi", "file"}, "requires explicit --relay"},
		{[]string{"--relay", "127.0.0.1:1", "send", "--multi", "--store", "file"}, "cannot be combined"},
		{[]string{"--relay", "127.0.0.1:1", "send", "--multi", "--max-receivers", "21", "file"}, "between 1 and 20"},
		{[]string{"--relay", "127.0.0.1:1", "send", "--multi", "--max-concurrent-receivers", "0", "file"}, "between 1 and 20"},
		{[]string{"--relay", "127.0.0.1:1", "send", "--multi", "--max-upload-rate", "-1", "file"}, "upload rate must"},
		{[]string{"--relay", "127.0.0.1:1", "send", "--multi", "--receiver-inflight", "9", "file"}, "must be 1..8"},
		{[]string{"send", "--max-upload-rate", "2MiB/s", "file"}, "require --multi"},
		{[]string{"send", "--receiver-inflight", "1", "file"}, "require --multi"},
		{[]string{"send", "--max-receivers", "2", "file"}, "requires --multi"},
		{[]string{"send", "--multi-resume", "file"}, "--multi-resume requires --multi"},
		{[]string{"--relay", "127.0.0.1:1", "send", "--multi", "--transport", "auto", "file"}, "requires --multi-resume"},
		{[]string{"--relay", "127.0.0.1:1", "send", "--multi", "--multi-resume", "--transport", "auto", "file"}, "explicit --tailcat-region"},
		{[]string{"send", "--tailcat-region", "region.json", "file"}, "requires --multi"},
		{[]string{"--relay", "127.0.0.1:1", "send", "--multi", "--transport", "relay", "--tailcat-region", "region.json", "file"}, "requires multi --transport"},
		{[]string{"send", "--multi-until", "2", "file"}, "require --multi"},
		{[]string{"--relay", "127.0.0.1:1", "send", "--multi", "--multi-until", "21", "file"}, "multi-until must be 0..20"},
		{[]string{"--relay", "127.0.0.1:1", "send", "--multi", "--multi-duration", "0s", "file"}, "multi-duration must be positive"},
	} {
		err := newApp().RunContext(context.Background(), append([]string{"croc", "--no-update-check"}, test.args...))
		if err == nil || !strings.Contains(err.Error(), test.want) {
			t.Fatalf("%v: %v", test.args, err)
		}
	}
}
