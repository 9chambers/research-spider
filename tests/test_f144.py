"""F144 family (Form 144 notices) on a synthetic filing: parsed as filed, credentials dropped,
validated against the header, fetched as full submissions."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from adapters import sec  # noqa: E402

DOC = """<SEC-HEADER>0000000001-26-000001.hdr.sgml : 20261008
<ACCEPTANCE-DATETIME>20261008161148
ACCESSION NUMBER:\t\t0000000001-26-000001
CONFORMED SUBMISSION TYPE:\t144
FILED AS OF DATE:\t\t20261008

SUBJECT COMPANY:\t

\tCOMPANY DATA:\t
\t\tCOMPANY CONFORMED NAME:\t\t\tACME CORP
\t\tCENTRAL INDEX KEY:\t\t\t0000000042

REPORTING-OWNER:\t

\tCOMPANY DATA:\t
\t\tCOMPANY CONFORMED NAME:\t\t\tDoe Jane
\t\tCENTRAL INDEX KEY:\t\t\t0000000099
</SEC-HEADER>
<XML>
<?xml version="1.0" encoding="UTF-8"?><edgarSubmission xmlns="http://www.sec.gov/edgar/ownership" xmlns:com="http://www.sec.gov/edgar/common">
<headerData><submissionType>144</submissionType><filerInfo><filer><filerCredentials><cik>0000000099</cik><ccc>SECRET12</ccc></filerCredentials></filer></filerInfo></headerData>
<formData><issuerInfo><issuerCik>0000000042</issuerCik><issuerName>ACME CORP</issuerName>
<nameOfPersonForWhoseAccountTheSecuritiesAreToBeSold>Doe Jane</nameOfPersonForWhoseAccountTheSecuritiesAreToBeSold>
<relationshipsToIssuer><relationshipToIssuer>Officer</relationshipToIssuer></relationshipsToIssuer></issuerInfo>
<securitiesInformation><securitiesClassTitle>Common</securitiesClassTitle><noOfUnitsSold>1000</noOfUnitsSold>
<aggregateMarketValue>50000.00</aggregateMarketValue><noOfUnitsOutstanding>1000000</noOfUnitsOutstanding>
<approxSaleDate>10/09/2026</approxSaleDate><securitiesExchangeName>NYSE</securitiesExchangeName></securitiesInformation>
<securitiesToBeSold><securitiesClassTitle>Common</securitiesClassTitle><acquiredDate>01/02/2026</acquiredDate>
<natureOfAcquisitionTransaction>Restricted Stock Vesting</natureOfAcquisitionTransaction><amountOfSecuritiesAcquired>1000</amountOfSecuritiesAcquired><isGiftTransaction>N</isGiftTransaction></securitiesToBeSold>
<nothingToReportFlagOnSecuritiesSoldInPast3Months>Y</nothingToReportFlagOnSecuritiesSoldInPast3Months>
<noticeSignature><noticeDate>10/08/2026</noticeDate><planAdoptionDates>06/01/2026</planAdoptionDates></noticeSignature>
</formData></edgarSubmission>
</XML>
"""
PATH = "/Archives/edgar/data/42/0000000001-26-000001.txt"


def _rec():
    rec = sec._filing(PATH, DOC.encode(), "F144")
    rec.update(event_type="F144", source_url="https://www.sec.gov" + PATH, index_form="144",
               index_ciks=[42], index_date="2026-10-08")
    return rec


def test_form144_parsed_as_filed_without_credentials():
    rec = _rec()
    d = rec["details"]
    assert rec["cik"] == "0000000042" and rec["company"] == "ACME CORP"
    assert rec["accepted_at"] == "2026-10-08T20:11:48Z" and rec["times"]["event_time"] is None
    assert d["person"] == "Doe Jane" and d["relationships"] == ["Officer"]
    assert d["securities"][0]["units_to_sell"] == "1000" and d["securities"][0]["approx_sale_date"] == "10/09/2026"
    assert d["nothing_sold_past_3_months"] == "Y" and d["plan_fields"] == {"planAdoptionDates": "06/01/2026"}
    assert "SECRET12" not in repr(rec)  # filer credentials never kept
    assert sec.validate(rec) == []


def test_form144_header_xml_mismatch_is_rejected():
    rec = _rec()
    rec["details"]["issuer_cik"] = "0000000043"
    assert any("issuerCik" in w for w in sec.validate(rec))


def test_day_index_fetches_full_submissions_for_f144():
    idx = ("144              ACME CORP      42   20261008   edgar/data/42/0000000001-26-000001.txt\n"
           "4                ACME CORP      42   20261008   edgar/data/42/0000000002-26-000002.txt\n").encode()
    from datetime import date
    children, bad = sec._day("https://www.sec.gov/Archives/edgar/daily-index/2026/QTR4/form.20261008.idx",
                             date(2026, 10, 8), idx, "F144")
    assert not bad and [c[0].rsplit("/", 1)[1] for c in children] == ["0000000001-26-000001.txt"]
