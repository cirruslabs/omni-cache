package commands

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/cirruslabs/omni-cache/pkg/server"
	"github.com/stretchr/testify/require"
)

func TestNewS3ClientCapsConnectionsPerHost(t *testing.T) {
	client, err := newS3Client(aws.Config{Region: "us-east-1"}, "")
	require.NoError(t, err)

	httpClient, ok := client.Options().HTTPClient.(*awshttp.BuildableClient)
	require.True(t, ok)
	require.Equal(t, server.MaxConnsPerHost, httpClient.GetTransport().MaxConnsPerHost)
}

func TestNewS3ClientWithEndpointCapsConnectionsPerHost(t *testing.T) {
	client, err := newS3Client(aws.Config{Region: "auto"}, "https://storage.example.com")
	require.NoError(t, err)

	httpClient, ok := client.Options().HTTPClient.(*awshttp.BuildableClient)
	require.True(t, ok)
	require.Equal(t, server.MaxConnsPerHost, httpClient.GetTransport().MaxConnsPerHost)
}
