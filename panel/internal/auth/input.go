package auth

import (
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"
)

const maxPasswordBytes = 4096

// Only validate new values. Existing credentials must still be usable verbatim.
func credentialSpace(r rune) bool { return unicode.IsSpace(r) || r == '\ufeff' }

func ValidateNewUsername(name string) error {
	trimmed := strings.TrimFunc(name, credentialSpace)
	switch {
	case trimmed == "":
		return errors.New("用户名不能为空")
	case name != trimmed:
		return errors.New("用户名首尾不能有空白字符")
	case strings.ContainsAny(name, "\r\n"):
		return errors.New("用户名不能包含换行符")
	case utf8.RuneCountInString(name) > 100:
		return errors.New("用户名不能超过100个字符")
	}
	return nil
}

func ValidateNewPassword(pass string) error {
	// A single-line password input cannot reproduce embedded line breaks.
	switch {
	case strings.TrimFunc(pass, credentialSpace) == "":
		return errors.New("密码不能为空")
	case strings.ContainsAny(pass, "\r\n"):
		return errors.New("密码不能包含换行符")
	case utf8.RuneCountInString(pass) < 6:
		return errors.New("密码至少需要6个字符")
	case len(pass) > maxPasswordBytes:
		return errors.New("密码按 UTF-8 编码不能超过4096字节")
	}
	return nil
}
