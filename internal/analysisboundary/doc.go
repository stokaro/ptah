// Package analysisboundary records which packages of this module can start a
// process on behalf of an analysis, and which result types Ptah publishes, and
// holds the tree to both lists.
//
// This repository has no written policy for processes that an analysis starts.
// So the tests pin the packages that can start one, each with its reason. A
// new one fails the test, and the change that adds it has to say why it is
// allowed or write the policy first (stokaro/ptah#2395).
//
// Libraries of other modules are outside the process list. Some of them start a
// helper that the user configured, as the credential chains of the cloud SDKs
// do.
package analysisboundary
