package internal

import (
	"strings"

	"github.com/go-playground/validator/v10"
)

var validate = validator.New()

func init() {
	validate.RegisterValidation("no_null_bytes", func(fl validator.FieldLevel) bool {
		return !strings.Contains(fl.Field().String(), "\x00")
	})
	validate.RegisterValidation("cron_fields", func(fl validator.FieldLevel) bool {
		_, err := parseCron(fl.Field().String())
		return err == nil
	})
}
