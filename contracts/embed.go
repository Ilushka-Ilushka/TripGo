// Package contracts embeds the unmodified course HTTP contract.
package contracts

import _ "embed"

//go:embed openapi/trip-service.openapi.yaml
var OpenAPI []byte
