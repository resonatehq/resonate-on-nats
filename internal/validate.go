package internal

import (
	"strings"

	"github.com/go-playground/validator/v10"
)

var validate = validator.New()

func init() {
	if err := validate.RegisterValidation("no_null_bytes", func(fl validator.FieldLevel) bool {
		return !strings.Contains(fl.Field().String(), "\x00")
	}); err != nil {
		panic(err)
	}
	if err := validate.RegisterValidation("cron_fields", func(fl validator.FieldLevel) bool {
		_, err := parseCron(fl.Field().String())
		return err == nil
	}); err != nil {
		panic(err)
	}
}
