package cloudtoken

// White-box testing required: the address of the ECR API is used for a request
// to AWS, which no test may make, so the public function cannot show it.

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	qt "github.com/frankban/quicktest"
)

func TestECREndpoint(t *testing.T) {
	tests := []struct {
		name     string
		variable string
		ignored  string
		base     *string
		opts     AWSECROptions
		want     string
	}{
		{name: "the public API", opts: AWSECROptions{Region: "eu-west-1", DNSSuffix: "amazonaws.com"}, want: "https://api.ecr.eu-west-1.amazonaws.com"},
		{
			name: "the FIPS API", opts: AWSECROptions{Region: "us-gov-west-1", DNSSuffix: "amazonaws.com", FIPS: true},
			want: "https://ecr-fips.us-gov-west-1.amazonaws.com",
		},
		{
			name: "the European Sovereign Cloud", opts: AWSECROptions{Region: "eusc-de-east-1", DNSSuffix: "amazonaws.eu"},
			want: "https://api.ecr.eusc-de-east-1.amazonaws.eu",
		},
		{
			name: "the FIPS endpoint of an isolated partition", opts: AWSECROptions{Region: "us-iso-east-1", DNSSuffix: "c2s.ic.gov", FIPS: true},
			want: "https://api.ecr-fips.us-iso-east-1.c2s.ic.gov",
		},
		{name: "a region in China", opts: AWSECROptions{Region: "cn-north-1", DNSSuffix: "amazonaws.com.cn"}, want: "https://api.ecr.cn-north-1.amazonaws.com.cn"},
		{name: "a dualstack host", opts: AWSECROptions{Region: "eu-west-1", DNSSuffix: "on.aws"}, want: "https://ecr.eu-west-1.api.aws"},
		{
			name: "the variable of the service", variable: "https://vpce.example", base: new("https://all.example"),
			opts: AWSECROptions{Region: "eu-west-1", DNSSuffix: "amazonaws.com"}, want: "https://vpce.example",
		},
		{
			name: "the endpoint of every service", base: new("https://all.example"),
			opts: AWSECROptions{Region: "eu-west-1", DNSSuffix: "amazonaws.com"}, want: "https://all.example",
		},
		{
			name: "configured endpoints ignored", variable: "https://vpce.example", ignored: "true",
			opts: AWSECROptions{Region: "eu-west-1", DNSSuffix: "amazonaws.com"}, want: "https://api.ecr.eu-west-1.amazonaws.com",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Setenv("AWS_ENDPOINT_URL_ECR", test.variable)
			c.Setenv("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", test.ignored)
			c.Assert(ecrEndpoint(aws.Config{BaseEndpoint: test.base}, test.opts), qt.Equals, test.want)
		})
	}
}
