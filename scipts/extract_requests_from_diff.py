import csv
from dataclasses import dataclass

@dataclass
class BrendRequest:
    origin_oem: str
    oem: str
    brend: str

requests = list()
with open('data/input/TiguarAnalogiesCompressed.csv', 'r', encoding='utf-8') as f:
    reader = csv.reader(f, delimiter=';')
    header = next(reader)
    header = list(map(str.strip, header))
    print(header)

    for row in reader:
        for rwi, bi in zip(row[1:], header):
            if rwi:
                requests.append(BrendRequest(origin_oem=row[0].strip(), oem=rwi.strip(), brend=bi))

with open('data/artifacts/TiguarAnalogies.brendtable.csv', 'w', encoding='utf-8') as f:
    writer = csv.writer(f, delimiter=';')
    writer.writerow(['origin_oem','oem','brend'])
    for req in requests:
        writer.writerow([req.origin_oem, req.oem, req.brend])
