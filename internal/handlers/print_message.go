package handlers

import (
	"errors"
	"log"
	"strings"
)

type PrintMessagePayload struct {
	Message string `json:"message"`
}

func PrintMessage(message string) {
	log.Println(message)
}

func IsValidPrintMessagePayload(payload PrintMessagePayload) error {
	if strings.TrimSpace(payload.Message) == "" {
		return errors.New("Invalid message")
	}

	return nil
}
