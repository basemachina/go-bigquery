package driver

import (
	"context"
	"database/sql/driver"

	"google.golang.org/api/option"
)

type bigQueryConnector struct {
	config bigQueryConfig
	opts   []option.ClientOption
}

var _ driver.Connector = (*bigQueryConnector)(nil)

// NewConnector returns a [driver.Connector] for [database/sql.OpenDB] that creates BigQuery clients with opts.
//
// Use it instead of a connection string when the credentials cannot be written in one,
// such as an [option.WithTokenSource] with a short-lived access token.
// dataset is the default dataset of queries, and may be empty.
func NewConnector(projectID, dataset string, opts ...option.ClientOption) driver.Connector {
	return &bigQueryConnector{
		config: bigQueryConfig{
			projectID: projectID,
			dataSet:   dataset,
		},
		opts: opts,
	}
}

// Connect does not pass ctx to the client. The client keeps its context for as long as the connection is pooled,
// but ctx is only valid while connecting.
func (c *bigQueryConnector) Connect(context.Context) (driver.Conn, error) {
	return newConnection(context.Background(), c.config, c.opts...)
}

func (c *bigQueryConnector) Driver() driver.Driver {
	return &bigQueryDriver{}
}
