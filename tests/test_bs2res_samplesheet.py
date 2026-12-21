import json

from bs2res import samplesheet as ss

V1 = """\ufeff[Header],,,,,,
IEMFileVersion,5,,,,,
Investigator Name,JDJ,,,,,
Experiment Name,M01234_0099,,,,,
Date,12/1/2026,,,,,
Workflow,GenerateFASTQ,,,,,
Chemistry,Amplicon,,,,,
,,,,,,
[Reads],,,,,,
151,,,,,,
151,,,,,,
,,,,,,
[Settings],,,,,,
Adapter,CTGTCTCTTATACACATCT,,,,,
,,,,,,
[Data],,,,,,
Sample_ID,Sample_Name,I7_Index_ID,index,I5_Index_ID,index2,Sample_Project,Description,Organism
2026JQ-00101,2026JQ-00101,N701,TAAGGCGA,S502,CTCTCTAT,ARLN,"isolate, plate 1",Klebsiella
2026JQ-00102,,N702,CGTACTAG,S502,CTCTCTAT,ARLN,,E. coli
"""

V2 = """[Header]
FileFormatVersion,2
RunName,VH00123_241205
InstrumentPlatform,NextSeq1k2k
IndexOrientation,Forward

[Reads]
Read1Cycles,151
Read2Cycles,151
Index1Cycles,10
Index2Cycles,10

[BCLConvert_Settings]
SoftwareVersion,4.2.7
AdapterRead1,CTGTCTCTTATACACATCT
FastqCompressionFormat,gzip

[BCLConvert_Data]
Lane,Sample_ID,Index,Index2
1,WA0000001,AACCGCGGTA,CTAGCGCTGT
2,WA0000001,AACCGCGGTA,CTAGCGCTGT
1,WA0000002,GGTTATAAAAGT,TCGATATCGA

[Cloud_Settings]
GeneratedVersion,1.13.0
[Cloud_Data]
Sample_ID,ProjectName,LibraryName,LibraryPrepKitName
WA0000001,SARS2-Surv,WA0000001_lib,IlluminaDNAPrep
WA0000002,SARS2-Surv,WA0000002_lib,IlluminaDNAPrep

[NewFutureApp_Settings]
Mode,Fast
[NewFutureApp_Data]
Sample_ID,Widget
WA0000002,blue
"""


def test_v1_sections_and_samples():
    parsed = ss.parse(V1)
    assert parsed["version"] == "1"
    assert parsed["sections"]["Reads"]["values"] == ["151", "151"]
    sheet = ss.normalize(parsed)
    assert sheet["reads"] == {"Read1Cycles": 151, "Read2Cycles": 151}
    assert sheet["settings"]["default"]["Adapter"] == "CTGTCTCTTATACACATCT"
    assert sheet["header"]["Experiment Name"] == "M01234_0099"
    a, b = sheet["samples"]
    assert a["id"] == "2026JQ-00101" and a["project"] == "ARLN" and a["index"] == "TAAGGCGA"
    assert a["description"] == "isolate, plate 1"                      # quoted comma kept
    assert a["extras"]["default"]["Organism"] == "Klebsiella"            # unknown column kept
    assert a["extras"]["default"]["I7_Index_ID"] == "N701"
    assert b["sample_name"] is None and b["index2"] == "CTCTCTAT"
    assert sheet["warnings"] == []


def test_v2_merges_lanes_and_apps_and_keeps_unknown_sections():
    sheet = ss.parse_and_normalize(V2)
    assert sheet["version"] == "2"
    assert sheet["reads"]["Index1Cycles"] == 10
    assert set(sheet["settings"]) == {"BCLConvert", "Cloud", "NewFutureApp"}
    s1, s2 = sheet["samples"]
    assert s1["id"] == "WA0000001" and s1["lanes"] == ["1", "2"]
    assert s1["applications"] == ["BCLConvert", "Cloud"]
    assert s1["project"] == "SARS2-Surv"
    assert s1["extras"]["Cloud"]["LibraryName"] == "WA0000001_lib"
    assert s2["extras"]["NewFutureApp"] == {"Widget": "blue"}
    assert "NewFutureApp" in s2["applications"]
    # 12-base index on a 10-cycle run is flagged, not fatal
    assert any("WA0000002" in w and "Index1Cycles" in w for w in sheet["warnings"])
    json.dumps(sheet)                                                    # serializable as-is


def test_version_detected_without_fileformatversion():
    text = V2.replace("FileFormatVersion,2\n", "")
    assert ss.parse(text)["version"] == "2"


def test_crlf_repeated_sections_missing_id_column():
    text = "[Header]\r\nA,1\r\n[Data]\r\nName,X\r\nfoo,1\r\n[Data]\r\nSample_ID\r\nS9\r\n"
    parsed = ss.parse(text)
    assert set(parsed["sections"]) == {"Header", "Data", "Data_2"}
    sheet = ss.normalize(parsed)
    assert [s["id"] for s in sheet["samples"]] == ["S9"]
    assert any("no Sample_ID" in w for w in sheet["warnings"])


def test_duplicate_sample_in_lane_warns_and_find_sample():
    text = "[Data]\nLane,Sample_ID,Sample_Name\n1,A,alpha\n1,A,alpha\n"
    sheet = ss.parse_and_normalize(text)
    assert any("more than once" in w for w in sheet["warnings"])
    assert ss.find_sample(sheet, "alpha")["id"] == "A"
    assert ss.find_sample(sheet, "a")["id"] == "A"
    assert ss.find_sample(sheet, "nope") is None
