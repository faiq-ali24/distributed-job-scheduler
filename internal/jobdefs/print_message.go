package jobdefs

import (
	"encoding/json"
	"errors"
	"log"
	"strings"
)

type PrintMessagePayload struct {
	Message string `json:"message"`
}

var PrintMessageJob JobDefinition = JobDefinition{
	Validate: isValidPrintMessagePayload,
	Execute:  printMessageHandler,
}

func PrintMessage(message string) {
	log.Println(message)
}

func isValidPrintMessagePayload(payload json.RawMessage) error {
	var printMessagePayload PrintMessagePayload
	if err := json.Unmarshal(payload, &printMessagePayload); err != nil {
		return err
	}

	if strings.TrimSpace(printMessagePayload.Message) == "" {
		return errors.New("Invalid message")
	}

	return nil
}

func printMessageHandler(payload json.RawMessage) error {
	var parsedPrintMessagePayload PrintMessagePayload

	if err := json.Unmarshal(payload, &parsedPrintMessagePayload); err != nil {
		return errors.New("Invalid payload")
	}

	if err := isValidPrintMessagePayload(payload); err != nil {
		return errors.New("Invalid payload")
	}

	PrintMessage(parsedPrintMessagePayload.Message)

	return nil
}
