/*
package main

import "fmt"

	func main() {
		fmt.Println("SentinalCore - Security Intelligence Platform")
		fmt.Println("Initialising system...")
	}
*/
package main

import (
	"encoding/json"
	"fmt"
	"net/netip"

	"github.com/harryt05/SentinelCore/internal/event"
)

func main() {
	securityEvent := event.NewSecurityEvent(
		event.AuthenticationFailure,
		event.Honeypot,
		"honeypot-01",
		"Failed SSH login attempt",
	)

	securityEvent.SourceIP = netip.MustParseAddr("192.0.2.10")
	securityEvent.DestinationIP = netip.MustParseAddr("192.0.2.20")

	securityEvent.Metadata["username"] = "admin"
	securityEvent.Metadata["protocol"] = "SSH"
	securityEvent.Metadata["port"] = 22

	if err := securityEvent.Validate(); err != nil {
		fmt.Println("Validation failed:", err)
		return
	}

	fmt.Println("Event validation successful")

	data, err := json.MarshalIndent(securityEvent, "", "    ")

	if err != nil {
		fmt.Println(err)
		return
	}

	fmt.Println(string(data))
}
