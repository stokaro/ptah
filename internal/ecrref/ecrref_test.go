package ecrref_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/ecrref"
)

const host = "123456789012.dkr.ecr.us-east-1.amazonaws.com"

func TestParse_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want ecrref.Reference
		text string
	}{
		{
			name: "a repository", raw: "ecr://" + host + "/team/app:v1", text: "ecr://" + host + "/team/app:v1",
			want: ecrref.Reference{
				SignIn: ecrref.SignIn{Registry: host, Region: "us-east-1", DNSSuffix: "amazonaws.com"}, Path: "team/app:v1",
			},
		},
		{
			name: "the registry alone", raw: "ECR://" + host + "/", text: "ecr://" + host,
			want: ecrref.Reference{SignIn: ecrref.SignIn{Registry: host, Region: "us-east-1", DNSSuffix: "amazonaws.com"}},
		},
		{
			name: "a role", raw: "ecr://" + host + "/app?role_arn=arn:aws:iam::210987654321:role/ci%2Bdeploy@team",
			text: "ecr://" + host + "/app?role_arn=arn:aws:iam::210987654321:role/ci%2Bdeploy@team",
			want: ecrref.Reference{
				SignIn: ecrref.SignIn{
					Registry: host, Region: "us-east-1", DNSSuffix: "amazonaws.com", RoleARN: "arn:aws:iam::210987654321:role/ci+deploy@team",
				}, Path: "app",
			},
		},
		{
			name: "a FIPS endpoint in GovCloud", raw: "ecr://123456789012.dkr.ecr-fips.us-gov-west-1.amazonaws.com/app",
			text: "ecr://123456789012.dkr.ecr-fips.us-gov-west-1.amazonaws.com/app",
			want: ecrref.Reference{
				SignIn: ecrref.SignIn{
					Registry: "123456789012.dkr.ecr-fips.us-gov-west-1.amazonaws.com", Region: "us-gov-west-1", DNSSuffix: "amazonaws.com", FIPS: true,
				}, Path: "app",
			},
		},
		{
			name: "a region in China", raw: "ecr://123456789012.dkr.ecr.cn-north-1.amazonaws.com.cn/app",
			text: "ecr://123456789012.dkr.ecr.cn-north-1.amazonaws.com.cn/app",
			want: ecrref.Reference{
				SignIn: ecrref.SignIn{
					Registry: "123456789012.dkr.ecr.cn-north-1.amazonaws.com.cn", Region: "cn-north-1", DNSSuffix: "amazonaws.com.cn",
				}, Path: "app",
			},
		},
		{
			name: "a dualstack host", raw: "ecr://123456789012.dkr-ecr.eu-west-1.on.aws/app",
			text: "ecr://123456789012.dkr-ecr.eu-west-1.on.aws/app",
			want: ecrref.Reference{
				SignIn: ecrref.SignIn{Registry: "123456789012.dkr-ecr.eu-west-1.on.aws", Region: "eu-west-1", DNSSuffix: "on.aws"}, Path: "app",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := ecrref.Parse(test.raw)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
			c.Assert(got.String(), qt.Equals, test.text)
			again, err := ecrref.Parse(got.String())
			c.Assert(err, qt.IsNil)
			c.Assert(again, qt.Equals, got)
		})
	}
}

// Each partition of AWS has a domain of its own, and a region names the one it
// is in.
func TestParse_EveryPartition_HappyPath(t *testing.T) {
	for region, suffix := range map[string]string{
		"ap-southeast-2": "amazonaws.com", "us-gov-east-1": "amazonaws.com", "cn-northwest-1": "amazonaws.com.cn",
		"eusc-de-east-1": "amazonaws.eu", "us-iso-east-1": "c2s.ic.gov", "us-isob-east-1": "sc2s.sgov.gov",
		"eu-isoe-west-1": "cloud.adc-e.uk", "us-isof-south-1": "csp.hci.ic.gov",
	} {
		t.Run(region, func(t *testing.T) {
			c := qt.New(t)
			registry := "123456789012.dkr.ecr." + region + "." + suffix

			got, err := ecrref.Parse("ecr://" + registry + "/app:v1")

			c.Assert(err, qt.IsNil)
			c.Assert(got.SignIn, qt.Equals, ecrref.SignIn{Registry: registry, Region: region, DNSSuffix: suffix})
		})
	}
}

func TestParse_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want string
	}{
		{name: "another scheme", raw: "oci://" + host + "/app", want: `invalid ecr:// reference: expected the ecr:// prefix`},
		{
			name: "credentials", raw: "ecr://AWS:hunter2@" + host + "/app",
			want: `invalid ecr:// reference: it carries credentials; Ptah signs in to Amazon ECR with the AWS credential chain`,
		},
		{name: "a public host", raw: "ecr://public.ecr.aws/team/app", want: `invalid ecr:// reference: "public.ecr.aws" is not the host .*`},
		{name: "a host that ends elsewhere", raw: "ecr://" + host + ".example.com/app", want: `invalid ecr:// reference: ".*" is not the host .*`},
		{name: "a port", raw: "ecr://" + host + ":8443/app", want: `invalid ecr:// reference: ".*" is not the host .*`},
		{name: "a fragment", raw: "ecr://" + host + "/app#v1", want: `invalid ecr:// reference: a fragment has no meaning here`},
		{name: "another parameter", raw: "ecr://" + host + "/app?profile=hunter2", want: `invalid ecr:// reference: unknown query parameter "profile"; the supported one is role_arn`},
		{name: "a role that is no ARN", raw: "ecr://" + host + "/app?role_arn=hunter2", want: `invalid ecr:// reference: role_arn takes one role ARN, .*`},
		{name: "an empty role", raw: "ecr://" + host + "/app?role_arn=", want: `invalid ecr:// reference: role_arn takes one role ARN, .*`},
		{name: "a malformed query", raw: "ecr://" + host + "/app?role_arn=%zzhunter2", want: `invalid ecr:// reference: cannot decode the query`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := ecrref.Parse(test.raw)
			c.Assert(err, qt.ErrorIs, ecrref.ErrInvalid)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(err.Error(), qt.Not(qt.Contains), "hunter2")
			c.Assert(got, qt.Equals, ecrref.Reference{})
		})
	}
}
