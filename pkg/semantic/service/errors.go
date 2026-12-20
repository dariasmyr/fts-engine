package service

import "errors"

var (
	ErrInvalidConfig           = errors.New("invalid service config")
	ErrModelServiceUnavailable = errors.New("cannot open model service")
)
