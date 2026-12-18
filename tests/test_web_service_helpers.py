"""
Tests functionalities related to the CoGEx web service serving INDRA Discovery
"""
import json

from indra.statements import Evidence, Agent, Activation
from indra_cogex.apps.utils import _stmt_to_row


def test__stmt_to_row():
    db_ev = Evidence._from_json(
        {
            "source_api": "biopax",
            "pmid": "12917261",
            "source_id": "http://pathwaycommons.org/pc12/Catalysis_8049495032c7bba740de082d7bf6c3da",
            "annotations": {
                "source_sub_id": "pid",
                "llm_verification": {
                    "verdict": "correct",
                    "error_category": None,
                    "explanation": "The evidence supports the statement.",
                },
            },
            "epistemics": {"direct": True},
            "text_refs": {"PMID": "12917261"},
            "source_hash": 7478359958559662154,
        }
    )
    a = Agent("a")
    b = Agent("b")
    db_stmt = Activation(a, b, evidence=[db_ev])
    db_stmt.llm_strength = "strong"
    source_counts = {"biopax": 1}
    (
        ev_array,
        english,
        stmt_hash,
        sources,
        total_evidence,
        badges,
        llm_correctness,
    ) = _stmt_to_row(
        stmt=db_stmt,
        cur_dict={},
        cur_counts={},
        source_counts=source_counts,
        include_belief_badge=True,
    )
    assert int(total_evidence) == 1
    assert "biopax" in ev_array
    assert "The evidence supports the statement." in ev_array
    assert sources == json.dumps(source_counts)
    assert english == '"<b>A</b> activates <b>b</b>."'
    assert llm_correctness == '{"level": "strong"}'


def test__stmt_to_row_medscan():
    # Setup test data
    db_ev_list = [
        Evidence._from_json(
            {
                "source_api": "medscan",
                "pmid": "12345678",
                "text_refs": {"PMID": "12345678"},
                "source_hash": 1234567890123456789,
            }
        ),
        Evidence._from_json(
            {
                "source_api": "signor",
                "pmid": "12345679",
                "text_refs": {"PMID": "12345679"},
                "source_hash": 1234567890123456790,
            }
        )
    ]
    a = Agent("x")
    b = Agent("y")
    db_stmt = Activation(a, b, evidence=db_ev_list)

    # Test Case 1: Default behavior (remove_medscan=True)
    source_counts_1 = {"medscan": 1, "signor": 1}
    (
        ev_array,
        english,
        stmt_hash,
        sources,
        total_evidence,
        badges,
        llm_correctness,
    ) = _stmt_to_row(
        stmt=db_stmt,
        cur_dict={},
        cur_counts={},
        source_counts=source_counts_1,
        include_belief_badge=True
    )
    assert int(total_evidence) == 2
    assert stmt_hash is not None
    assert "signor" in ev_array
    assert "medscan" not in ev_array
    assert sources == '{"signor": 1}'
    assert english == '"<b>X</b> activates <b>y</b>."'
    assert '"num": 1,' in badges
    assert llm_correctness == "null"

    # Test Case 2: Include medscan (remove_medscan=False)
    source_counts_2 = {"medscan": 1, "signor": 1}
    (
        ev_array,
        english,
        stmt_hash,
        sources,
        total_evidence,
        badges,
        llm_correctness,
    ) = _stmt_to_row(
        stmt=db_stmt,
        cur_dict={},
        cur_counts={},
        source_counts=source_counts_2,
        include_belief_badge=True,
        remove_medscan=False
    )
    assert int(total_evidence) == 2
    assert stmt_hash is not None
    assert "signor" in ev_array
    assert "medscan" in ev_array
    assert sources == '{"medscan": 1, "signor": 1}'
    assert english == '"<b>X</b> activates <b>y</b>."'
    assert '"num": 2,' in badges
