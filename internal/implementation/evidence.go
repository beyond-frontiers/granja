package implementation

import (
	"errors"
	"fmt"
)

// EvidenceProducer is the role that produced a piece of evidence (proposal §3.1).
// planner, tester and reviewer are invocation roles; integrator, publisher and
// accountant are Granja-side components.
type EvidenceProducer string

const (
	EvidenceProducerPlanner    EvidenceProducer = "planner"
	EvidenceProducerTester     EvidenceProducer = "tester"
	EvidenceProducerReviewer   EvidenceProducer = "reviewer"
	EvidenceProducerIntegrator EvidenceProducer = "integrator"
	EvidenceProducerPublisher  EvidenceProducer = "publisher"
	EvidenceProducerAccountant EvidenceProducer = "accountant"
)

// stringDetailMembers are the detail members EvaluateSuccess reads as strings.
var stringDetailMembers = map[EvidencePurpose][]string{
	EvidencePurposeCI:              {"required_ci"},
	EvidencePurposeUsageSettlement: {"accounting"},
}

// EvidenceDetailString returns a string member of evidence detail, parsed as
// EvaluateSuccess parses detail; false when the detail is malformed or repeats a
// member, or the member is missing, null or not a string.
func EvidenceDetailString(detail []byte, name string) (string, bool) {
	return detailStringMember(detail, name)
}

// ValidateEvidenceDetail checks evidence detail with the parsing EvaluateSuccess
// reads it by: one UTF-8 JSON object with no repeated member, and for ci and
// usage_settlement the members success reads, with the JSON type it expects.
// Values are not judged: a recorded required_ci of "failed" or reserved of 5 is a
// fact that success refuses later. The error text completes "evidence detail …".
func ValidateEvidenceDetail(purpose EvidencePurpose, detail []byte) error {
	if _, ok := detailMembers(detail); !ok {
		return errors.New("is not one JSON object without repeated members")
	}
	for _, name := range stringDetailMembers[purpose] {
		if _, ok := detailStringMember(detail, name); !ok {
			return fmt.Errorf("has no string member %s", name)
		}
	}
	if purpose == EvidencePurposeUsageSettlement {
		if _, ok := detailInteger(detail, "reserved"); !ok {
			return errors.New("has no integer member reserved")
		}
	}
	return nil
}
