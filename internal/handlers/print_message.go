package handlers

import (
	"encoding/json"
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

func PrintMessageHandler(payload json.RawMessage) error {
	var parsedPrintMessagePayload PrintMessagePayload

	if err := json.Unmarshal(payload, &parsedPrintMessagePayload); err != nil {
		return errors.New("Invalid payload")
	}

	if err := IsValidPrintMessagePayload(parsedPrintMessagePayload); err != nil {
		return errors.New("Invalid payload")
	}

	PrintMessage(parsedPrintMessagePayload.Message)

	return nil
}
