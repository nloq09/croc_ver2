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
		{[]string{"send", "--multi", "file"}, "requires explicit --relay"},
		{[]string{"--relay", "127.0.0.1:1", "send", "--multi", "--store", "file"}, "cannot be combined"},
		{[]string{"--relay", "127.0.0.1:1", "send", "--multi", "--max-receivers", "6", "file"}, "between 2 and 5"},
		{[]string{"send", "--max-receivers", "2", "file"}, "requires --multi"},
		{[]string{"send", "--multi-resume", "file"}, "--multi-resume requires --multi"},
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
