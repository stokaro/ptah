package provider_test

import (
	"strconv"
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

func BenchmarkBatchValidation(b *testing.B) {
	for _, size := range []int{500, 2000} {
		render, request, batch := omissionExchange()
		list, tables := &protocol.ListSeedTablesRequest{SessionId: "session"}, &protocol.SeedTables{}
		source, decode, reply := sourceExchange()
		doc := reply.Documents[0]
		first, subject := doc.Fragments[0].Values[0], doc.Coverage.Subjects[0]
		doc.Fragments[0].Values = nil
		doc.Coverage.Subjects = nil
		for i := range size {
			name := "item" + strconv.Itoa(i)
			omission := typeModifierOmission()
			omission.Name = name
			batch.Omissions = append(batch.Omissions, omission)
			tables.Tables = append(tables.Tables, &protocol.Reference{Kind: "table", Name: name})
			value, row := proto.CloneOf(first), proto.CloneOf(subject)
			value.Value.Id = name
			value.Value.Value.Owner.Name, value.Value.NormalizedOwner.Name = name, name
			row.Subject.Name, row.NormalizedSubject.Name = name, name
			doc.Fragments[0].Values = append(doc.Fragments[0].Values, value)
			doc.Coverage.Subjects = append(doc.Coverage.Subjects, row)
		}
		for _, benchmark := range []struct {
			name     string
			validate func() error
		}{
			{"omissions", func() error { return provider.ValidateRenderedBatch(render, request, batch) }},
			{"tables", func() error { return provider.ValidateSeedTables(list, tables) }},
			{"values", func() error { return provider.ValidateDecodedSource(source, decode, reply) }},
		} {
			b.Run(benchmark.name+"/"+strconv.Itoa(size), func(b *testing.B) {
				c := qt.New(b)
				for b.Loop() {
					c.Assert(benchmark.validate(), qt.IsNil)
				}
			})
		}
	}
}
