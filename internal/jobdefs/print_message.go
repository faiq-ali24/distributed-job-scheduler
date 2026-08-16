package jobdefs

import (
	"context"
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

func PrintMessage(stopCtx context.Context, message string) error {
	if stopCtx.Err() != nil {
		return stopCtx.Err()
	}

	log.Println(message)
	return nil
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

func printMessageHandler(stopCtx context.Context, payload json.RawMessage) error {
	var parsedPrintMessagePayload PrintMessagePayload

	if err := json.Unmarshal(payload, &parsedPrintMessagePayload); err != nil {
		return errors.New("Invalid payload")
	}

	if err := isValidPrintMessagePayload(payload); err != nil {
		return errors.New("Invalid payload")
	}

	return PrintMessage(stopCtx, parsedPrintMessagePayload.Message)
}
