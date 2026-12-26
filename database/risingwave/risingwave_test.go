package risingwave

import (
	"context"
	"database/sql"
	sqldriver "database/sql/driver"
	"fmt"
	"io"
	"log"
	"strings"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	dt "github.com/golang-migrate/migrate/v4/database/testing"
	"github.com/golang-migrate/migrate/v4/dktesting"
	_ "github.com/golang-migrate/migrate/v4/source/file"
)

const defaultPort = 4566

var (
	opts = dktesting.Options{
		ExposedPorts: []uint16{defaultPort},
		PortRequired: true,
		Env:          map[string]string{"ENABLE_TELEMETRY": "false"},
		Timeout:      3 * time.Minute,
		PullTimeout:  3 * time.Minute,
		ReadyFunc:    isReady,
	}

	specs = []dktesting.ContainerSpec{
		{
			ImageName: "risingwavelabs/risingwave:v2.8.0", Options: opts,
		},
		{
			ImageName: "risingwavelabs/risingwave:v3.0.0", Options: opts,
		},
		{
			ImageName: "risingwavelabs/risingwave:v3.1.0", Options: opts,
		},
	}
)

func rwConnString(host, port string, options ...string) string {
	options = append(options, "sslmode=disable")
	return fmt.Sprintf("postgres://root@%s:%s/dev?%s", host, port, strings.Join(options, "&"))

}

func isReady(ctx context.Context, c dktesting.ContainerInfo) bool {
	ip, port, err := c.Port(defaultPort)
	if err != nil {
		return false
	}
	db, err := sql.Open("postgres", rwConnString(ip, port))
	if err != nil {
		return false
	}
	defer func() {
		if err := db.Close(); err != nil {
			log.Println("close error:", err)
		}
	}()
	if err = db.PingContext(ctx); err != nil {
		switch err {
		case sqldriver.ErrBadConn, io.EOF:
			return false
		default:
			fmt.Println(err)
		}
		return false
	}

	return true
}

func Test(t *testing.T) {
	dktesting.ParallelTest(t, specs, func(t *testing.T, c dktesting.ContainerInfo) {
		ip, port, err := c.Port(defaultPort)
		if err != nil {
			t.Fatal(err)
		}
		connStr := rwConnString(ip, port)
		rw := &RisingWave{}
		d, err := rw.Open(connStr)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := d.Close(); err != nil {
				t.Error(err)
			}
		}()
		dt.Test(t, d, []byte("SELECT 1"))
	})
}

func TestMigrate(t *testing.T) {
	dktesting.ParallelTest(t, specs, func(t *testing.T, c dktesting.ContainerInfo) {
		ip, port, err := c.Port(defaultPort)
		if err != nil {
			t.Fatal(err)
		}

		connStr := rwConnString(ip, port)
		rw := &RisingWave{}
		d, err := rw.Open(connStr)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := d.Close(); err != nil {
				t.Error(err)
			}
		}()
		m, err := migrate.NewWithDatabaseInstance("file://./examples/migrations", "risingwave", d)
		if err != nil {
			t.Fatal(err)
		}
		dt.TestMigrate(t, m)
	})
}
