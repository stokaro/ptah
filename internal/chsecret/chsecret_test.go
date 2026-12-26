package chsecret_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/chsecret"
)

// Each row is a call or a storage clause in which ClickHouse 26.12 hides PW in
// its own query log. The value stands in place of PW.
func TestFind_ALiteralSecret(t *testing.T) {
	tests := []struct {
		sql  string
		want string
	}{
		{sql: "mysql('h:1','db','t','u','PW')", want: "mysql(...)"},
		{sql: "MySQL('h:1','db','t','u','PW')", want: "MySQL(...)"},
		{sql: "`MySQL`('h:1', 'db', 't', 'u', 'PW', 1, 'x')", want: "MySQL(...)"},
		{sql: "postgresql('h:1','db','t','u','PW','sch')", want: "postgresql(...)"},
		{sql: "mongodb('h:1','db','c','u','PW','a Int')", want: "mongodb(...)"},
		{sql: "mongodb('mongodb://u:PW@h:1/db','c','a Int')", want: "mongodb(...)"},
		{sql: "redis('h:1','k','k String',0,'PW')", want: "redis(...)"},
		{sql: "Redis('h:1',0,'PW') PRIMARY KEY a", want: "Redis(...)"},
		{sql: "ExternalDistributed('MySQL','h:1','db','t','u','PW')", want: "ExternalDistributed(...)"},
		{sql: "MaterializedPostgreSQL('h:1','db','t','u','PW')", want: "MaterializedPostgreSQL(...)"},
		{sql: "s3('http://h:1/x','K','PW','CSV')", want: "s3(...)"},
		{sql: "s3('http://h:1/x','K','PW')", want: "s3(...)"},
		{sql: "s3('http://h:1/x', secret_access_key='PW')", want: "s3(...)"},
		{sql: "s3Cluster('default','http://h:1/x','K','PW','CSV')", want: "s3Cluster(...)"},
		{sql: "S3Queue('http://h:1/x','K','PW','CSV') SETTINGS mode='unordered'", want: "S3Queue(...)"},
		{sql: "iceberg('http://h:1/x','K','PW')", want: "iceberg(...)"},
		{sql: "remote('h:1','db','t','u','PW')", want: "remote(...)"},
		{sql: "remote('h:1','db.t','u','PW')", want: "remote(...)"},
		{sql: "remote('h:1',db.t,'u','PW')", want: "remote(...)"},
		{sql: "remoteSecure('h:1',db,t,'u','PW')", want: "remoteSecure(...)"},
		{sql: "remote('h:1',merge('db','t.*'),'u','PW')", want: "remote(...)"},
		{sql: "azureBlobStorage('http://h:1/','c','p','acc','PW','CSV')", want: "azureBlobStorage(...)"},
		{sql: "azureBlobStorage('DefaultEndpointsProtocol=http;AccountName=a;AccountKey=PW;EndpointSuffix=x','c','p','CSV')", want: "azureBlobStorage(...)"},
		{sql: "url('http://u:" + "PW@h:1/x','CSV','a Int')", want: "url(...)"},
		{sql: "url('http://h:1/x','CSV','a Int',headers('Authorization'='PW'))", want: "url(...)"},
		{sql: "arrowFlight('h:1','d','u','PW')", want: "arrowFlight(...)"},
		{sql: "YTsaurus('http://h:1','//p','PW')", want: "YTsaurus(...)"},
		{sql: "bigquery('a','b','c','PW')", want: "bigquery(...)"},
		{sql: "elasticsearch('http://h:1','i','u','PW')", want: "elasticsearch(...)"},
		{sql: "jdbc('jdbc:mysql://h/?user=u&password=PW','s','t')", want: "jdbc(...)"},
		{sql: "odbc('DSN=x;Password=PW','s','t')", want: "odbc(...)"},
		{sql: "hdfs('hdfs://u:" + "PW@h:1/x','CSV','a Int')", want: "hdfs(...)"},
		{sql: "MySQL(creds, password = 'PW')", want: "MySQL(...)"},
		{sql: "RabbitMQ SETTINGS rabbitmq_host_port='h:1', rabbitmq_password='PW'", want: "rabbitmq_password"},
		{sql: "NATS SETTINGS nats_url='h:1', nats_format='CSV', nats_token='PW'", want: "nats_token"},
		{sql: "Kafka SETTINGS kafka_topic_list='t', kafka_sasl_password='PW'", want: "kafka_sasl_password"},
		{sql: "Kafka SETTINGS `kafka_num_consumers` = -1, kafka_sasl_password = 'PW'", want: "kafka_sasl_password"},
		{sql: "RabbitMQ SETTINGS rabbitmq_address='amqp://u:" + "PW@h:5672/v', rabbitmq_format='CSV'", want: "rabbitmq_address"},
		{sql: "NATS SETTINGS nats_url='nats://u:" + "PW@h:4222', nats_subjects='s'", want: "nats_url"},
		{sql: "Kafka SETTINGS kafka_format='AvroConfluent', format_avro_schema_registry_url='http://u:" + "PW@h:8081'", want: "format_avro_schema_registry_url"},
		{sql: "MergeTree ORDER BY a SETTINGS disk = disk(type = web, endpoint='https://u:" + "PW@h/x/')", want: "disk(...)"},
		{sql: "MergeTree ORDER BY a SETTINGS disk = disk(type = cache, disk = disk(type = s3, access_key_id = 'K', secret_access_key = 'PW'))", want: "disk(...)"},
		{sql: "Kafka SETTINGS a = f(1), kafka_sasl_password = 'PW'", want: "kafka_sasl_password"},
		{sql: "MySQL('h:1','db','t','u',concat('PW','z'))", want: "MySQL(...)"},
		{sql: "MySQL(creds, password = concat('PW','z'))", want: "MySQL(...)"},
		{sql: "s3('http://h:1/x',concat('K','L'),'PW','CSV')", want: "s3(...)"},
		{sql: "s3('http://h:1/x','K',concat('PW','z'),'CSV')", want: "s3(...)"},
		{sql: "url('https://h/x?api_key=PW','CSV')", want: "url(...)"},
		{sql: "url('https://h/x?sort_key=id&X-Amz-Signature=PW','CSV')", want: "url(...)"},
		{sql: "SELECT a FROM t JOIN (SELECT id FROM postgresql('h:5432','db','t','u','PW')) USING (id)", want: "postgresql(...)"},
	}
	for _, test := range tests {
		t.Run(test.sql, func(t *testing.T) {
			for _, secret := range []string{"S3cretPw", "s3cr%et-p@ss", "x"} {
				c := qt.New(t)
				c.Assert(chsecret.Find(strings.ReplaceAll(test.sql, "PW", secret)), qt.Equals, test.want)
			}
		})
	}
}

// SQL that holds no literal secret, or a literal that is no secret, is left
// alone: the first rows are the ones ClickHouse 26.12 prints as written.
func TestFind_NoSecret(t *testing.T) {
	tests := []string{
		"s3('http://h:1/x','CSV','a Int')",
		"s3('http://h:1/x','CSV','a Int','gzip')",
		"S3('http://h:1/x','CSV','gzip')",
		"azureBlobStorage('http://h:1/','c','p','CSV','gzip','a Int')",
		"s3('http://h:1/x', NOSIGN, 'CSV')",
		"s3('http://h:1/x', 'NOSIGN', 'CSV')",
		"s3('http://h:1/x','AFormatOfALaterRelease','id UInt64, name LowCardinality(String)')",
		"MySQL(creds, table='t')",
		"MySQL(creds, database = 'db', table = 't')",
		"s3(creds, filename = 'x.csv', format = 'CSV')",
		"s3(creds, access_key_id = 'K')",
		"MySQL('h:1','db','t','u','')",
		"MySQL('h:1','db','t','u',{pw:String})",
		"remote('h:1','db','t')",
		"remote('h:1',db.t)",
		"redis('h:1','k','k String',0)",
		"Redis('h:1',0)",
		"url('https://h/x.csv','CSV','a Int')",
		"url('https://h/x','CSV','a Int',headers('Accept'='text/csv'))",
		"ReplicatedMergeTree('/clickhouse/tables/{shard}/t','{replica}') ORDER BY id SETTINGS index_granularity = 8192",
		"MergeTree ORDER BY key SETTINGS storage_policy = 'keys'",
		"RabbitMQ SETTINGS rabbitmq_host_port='h:1', rabbitmq_password=''",
		"SELECT id FROM (SELECT id, password FROM users SETTINGS max_threads = 1) WHERE password = 'x'",
		"SELECT id FROM users WHERE password = 'x' AND token = 'y'",
		"SELECT id FROM settings WHERE access_token = 'none'",
		"SELECT settings, password = 'x' FROM t",
		"URL('https://h/x?sort_key=id','CSV')",
		"URL('https://h/x?key=orders_2024','CSV')",
		"URL('http://h:8080/a:b@c/x.csv','CSV')",
		"RabbitMQ SETTINGS rabbitmq_address='amqp://h:5672/v', rabbitmq_routing_key_list='orders,users'",
		"MergeTree ORDER BY a SETTINGS disk = disk(type = web, endpoint='https://h/x/')",
		"s3('http://h:1/x', headers('Accept'='text/csv'), 'CSV')",
		"s3('http://h:1/x', extra_credentials(role_arn = 'arn:x'), 'CSV')",
		"SELECT mysql, s3 FROM t WHERE name = 'mysql(a,b,c,d,e)'",
	}
	for _, sql := range tests {
		t.Run(sql, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chsecret.Find(sql), qt.Equals, "")
		})
	}
}
