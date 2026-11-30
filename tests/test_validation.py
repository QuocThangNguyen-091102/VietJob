import copy

import pytest

from crawlers.validation import validate_records

VALID_JOB = {
    "jobId": 2122529,
    "jobTitle": "Data Engineer",
    "jobUrl": "https://www.vietnamworks.com/data-engineer-2122529-jv",
    "companyName": "ACME",
    "companyId": 7440,
    "companySize": "",
    "approvedOn": "2026-11-23T15:54:45+07:00",
    "createdOn": "2026-10-22T16:09:57+07:00",
    "expiredOn": "2026-12-23T23:59:59+07:00",
    "lastUpdatedOn": "2026-11-23T15:54:45+07:00",
    "salaryMin": 0,
    "salaryMax": 30000000,
    "salaryCurrency": "VND",
    "isSalaryVisible": True,
    "salaryPeriodId": 1,
    "skills": [{"skillId": 1, "skillName": "SQL", "skillWeight": 100}],
    "workingLocations": [{"cityNameVI": "Hà Nội"}],
    "jobLevel": "Experienced (non-manager)",
    "jobFunction": {"parentId": 5, "children": [{"id": 27, "name": "Data Engineer/Data Analyst/AI"}]},
    "yearsOfExperience": 3,
    "extraFieldFromApi": "được phép",
}


def mutated(**changes):
    job = copy.deepcopy(VALID_JOB)
    for key, value in changes.items():
        if value is ...:
            job.pop(key)
        else:
            job[key] = value
    return job


def test_valid_record_passes():
    result = validate_records("vietnamworks", [VALID_JOB])
    assert len(result.valid) == 1 and not result.invalid


def test_null_locations_allowed():
    result = validate_records("vietnamworks", [mutated(workingLocations=None)])
    assert len(result.valid) == 1


@pytest.mark.parametrize(
    "changes, expected_path",
    [
        ({"jobId": ...}, "<root>"),                      # thiếu trường bắt buộc
        ({"jobId": "2122529"}, "jobId"),                 # sai kiểu
        ({"salaryCurrency": "EUR"}, "salaryCurrency"),   # đơn vị tiền chưa hỗ trợ
        ({"salaryMin": -1}, "salaryMin"),
        ({"approvedOn": "23/11/2026"}, "approvedOn"),
        ({"jobTitle": ""}, "jobTitle"),
    ],
)
def test_invalid_records_go_to_quarantine(changes, expected_path):
    result = validate_records("vietnamworks", [VALID_JOB, mutated(**changes)])
    assert len(result.valid) == 1
    assert len(result.invalid) == 1
    assert result.invalid_ratio == 0.5
    errors = result.invalid[0]["errors"]
    assert any(e.startswith(expected_path) for e in errors), errors
    # Bản ghi gốc được giữ nguyên để điều tra
    assert result.invalid[0]["record"]["jobTitle"] == mutated(**changes).get("jobTitle")
