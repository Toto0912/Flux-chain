package auth

import (
	"strings"
	"testing"
)

func TestNewCredentialLimits(t *testing.T) {
	for _, name := range []string{"", " padded", "padded\t", "\u3000full", "end\u0085", "\ufeffname", "a\nb", strings.Repeat("文", 101)} {
		if ValidateNewUsername(name) == nil {
			t.Errorf("accepted invalid username %q", name)
		}
	}
	for _, name := range []string{"陆", "张三", "张 三", strings.Repeat("山", 100)} {
		if err := ValidateNewUsername(name); err != nil {
			t.Error(err)
		}
	}
	for _, p := range []string{"五个字符短", "🪴🪴🪴", "      ", "first\rsecond", strings.Repeat("🪴", 1024) + "a"} {
		if ValidateNewPassword(p) == nil {
			t.Errorf("accepted invalid password of %d bytes", len(p))
		}
	}
	for _, p := range []string{" 🪴abc ", "六个汉字密码", strings.Repeat("🪴", 1024)} {
		if err := ValidateNewPassword(p); err != nil {
			t.Error(err)
		}
	}
}
