// A Pub/Sub server in memory, for the tests of Kite.
package main

import (
	"log"
	"net"
	"os"
	"strconv"

	"cloud.google.com/go/pubsub/v2/pstest"
)

func main() {
	_, port, err := net.SplitHostPort(os.Args[1])
	if err != nil {
		log.Fatal(err)
	}
	number, err := strconv.Atoi(port)
	if err != nil {
		log.Fatal(err)
	}
	log.Print("listening on ", pstest.NewServerWithPort(number).Addr)
	select {}
}
