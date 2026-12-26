// Package tripcommands translates Kafka commands into trip creation requests.
package tripcommands

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/Ilushka-Ilushka/TripGo/internal/model"
)

// Use exact object keys: encoding/json struct matching would let a future
// field named Price overwrite price. Never include untrusted input in errors.
type object map[string]json.RawMessage

func (o object) required(name string, dst any) error {
	raw := o[name]
	if len(raw) == 0 || string(raw) == "null" || json.Unmarshal(raw, dst) != nil {
		return fmt.Errorf("missing or invalid %s", name)
	}
	return nil
}

func (o object) id(name string) (uuid.UUID, error) {
	var value string
	if err := o.required(name, &value); err != nil {
		return uuid.Nil, err
	}
	id, err := uuid.Parse(value)
	if err != nil || len(value) != 36 || id == uuid.Nil {
		return uuid.Nil, fmt.Errorf("invalid %s", name)
	}
	return id, nil
}

func (o object) point(name string, dst *model.Coordinates) error {
	var p object
	if err := o.required(name, &p); err != nil {
		return err
	}
	if err := p.required("latitude", &dst.Latitude); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	if err := p.required("longitude", &dst.Longitude); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	return nil
}

func decode(key, body []byte) (model.CreateTripCommand, error) {
	var cmd model.CreateTripCommand
	var wire object
	if json.Unmarshal(body, &wire) != nil {
		return cmd, errors.New("invalid command JSON")
	}
	var err error
	if cmd.CommandID, err = wire.id("command_id"); err != nil {
		return cmd, err
	}
	if cmd.Data.DriverID, err = wire.id("driver_id"); err != nil {
		return cmd, err
	}
	if cmd.Data.UserID, err = wire.id("user_id"); err != nil {
		return cmd, err
	}
	if string(key) != cmd.Data.DriverID.String() {
		return cmd, errors.New("record key must match canonical driver_id")
	}
	if err = wire.required("price", &cmd.Data.Price); err != nil {
		return cmd, err
	}
	if err = wire.point("start_point", &cmd.Data.Start); err != nil {
		return cmd, err
	}
	if err = wire.point("end_point", &cmd.Data.End); err != nil {
		return cmd, err
	}
	if err = wire.required("issued_at", &cmd.IssuedAt); err != nil {
		return cmd, err
	}
	if _, offset := cmd.IssuedAt.Zone(); offset != 0 || cmd.IssuedAt.IsZero() {
		return cmd, errors.New("issued_at must be a nonzero UTC time")
	}
	cmd.IssuedAt = cmd.IssuedAt.UTC()
	return cmd, cmd.Data.Validate()
}
