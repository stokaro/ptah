package providerhost

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/internal/parser"
	"ptah.run/internal/providersource"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

func checkSQLStatementClaims(description *protocol.Description) error {
	for _, engine := range description.GetEngines() {
		for _, claim := range engine.GetSqlSchema().GetStatements() {
			if !parser.MayClaimSQLDeclaration(claim.GetWords()) {
				return fmt.Errorf("%w: engine %q cannot claim SQL declaration %q in the shared grammar",
					provider.ErrProtocol, engine.GetId(), claim.GetWords())
			}
		}
	}
	return nil
}

func (h *Host) sqlStatementExtension(engine *protocol.Engine) (sqlext.Extension, bool) {
	claims := engine.GetSqlSchema().GetStatements()
	if len(claims) == 0 {
		return sqlext.Extension{}, false
	}
	extension := sqlext.Extension{Owner: h.description.GetProviderId(), Targets: []string{engine.GetId()},
		Parser: sqlStatementParser{host: h, engine: engine}}
	for _, claim := range claims {
		extension.Patterns = append(extension.Patterns, sqlext.Pattern{
			Name: claim.GetSelector(), Site: sqlext.Statement, Words: slices.Clone(claim.GetWords()), Targeted: true,
		})
		for _, kind := range claim.GetModels() {
			if !slices.Contains(extension.Kinds, schemaext.Kind(kind)) {
				extension.Kinds = append(extension.Kinds, schemaext.Kind(kind))
			}
		}
	}
	extension.Coverage = func(sqlext.CoverageRequest) (schemaext.Coverage, error) {
		return h.sqlClaimCoverage(engine.GetId(), extension.Kinds, sqlext.Statement)
	}
	return extension, true
}

type sqlStatementParser struct {
	host   *Host
	engine *protocol.Engine
}

func (p sqlStatementParser) ParseSQL(ctx context.Context, request sqlext.Request) (sqlext.Result, error) {
	statements := make([]providersource.Statement, 0, len(request.Claims))
	for _, claim := range request.Claims {
		claims := p.engine.GetSqlSchema().GetStatements()
		index := slices.IndexFunc(claims, func(declared *protocol.SQLStatementClaim) bool {
			return declared.GetSelector() == claim.Pattern
		})
		if index < 0 || claim.Site != sqlext.Statement {
			return sqlext.Result{}, fmt.Errorf("%w: SQL statement pattern %q at %s", schemaext.ErrInvalidValue, claim.Pattern, claim.Site)
		}
		statements = append(statements, providersource.Statement{Claim: claims[index], Text: claim.Text, Start: claim.Written})
	}
	values, err := p.decode(ctx, request.Length, statements)
	if err == nil {
		return sqlext.Result{Values: values}, nil
	}
	if ctx.Err() == nil && len(statements) > 1 {
		for i, statement := range statements {
			if _, alone := p.decode(ctx, request.Length, []providersource.Statement{statement}); alone != nil {
				return sqlext.Result{}, statementRefusal(request.Claims[i], alone)
			}
		}
	}
	return sqlext.Result{}, statementRefusal(request.Claims[0], err)
}

func (p sqlStatementParser) decode(ctx context.Context, length int, statements []providersource.Statement) ([]sqlext.Value, error) {
	request, err := providersource.SQLStatements(ctx, p.engine, length, statements)
	if err != nil {
		return nil, err
	}
	decoded, err := p.host.client.DecodeSource(ctx, request)
	if err != nil {
		return nil, err
	}
	fragments := decoded.GetDocuments()[0].GetFragments()
	values := make([]sqlext.Value, len(fragments))
	for i, fragment := range fragments {
		values[i].Statement = sqlDeclaration(p.host.description.GetProviderId() + "/sql-declaration")
		for _, value := range fragment.GetValues() {
			declaration, err := p.host.decodedValue(p.engine.GetId(), value)
			if err != nil {
				return nil, err
			}
			values[i].Objects = append(values[i].Objects, schemaext.Object{Ref: declaration.subject, Value: declaration.value,
				Targets: []string{p.engine.GetId()}})
		}
	}
	return values, nil
}

func statementRefusal(claim sqlext.Claim, err error) error {
	if _, placed := errors.AsType[*ptaherr.ParseError](err); placed {
		return err
	}
	return ptaherr.At(claim.Offset, fmt.Errorf("provider SQL declaration: %w", err))
}

// sqlDeclaration marks a source statement whose schema effects are already
// represented by its objects. Execution uses those objects' planned units.
type sqlDeclaration schemaext.Kind

func (d sqlDeclaration) Kind() schemaext.Kind { return schemaext.Kind(d) }

func (d sqlDeclaration) CloneExtension() ast.ExtensionPayload { return d }
