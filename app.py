"""Streaming-style ETL with validated events, idempotent storage, dead letters and analytics."""
import json, sqlite3, os
from pathlib import Path
from datetime import datetime, timezone
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field, ValidationError

class Event(BaseModel):
    id:str=Field(min_length=1,max_length=100)
    timestamp:datetime
    category:str=Field(min_length=1,max_length=100)
    amount:float=Field(ge=0,le=1e9,allow_inf_nan=False)
    quantity:int=Field(gt=0,le=10000)

class Pipeline:
    def __init__(self,path):
        self.path=path
        with self.connect() as c:
            c.executescript('''
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS events(id TEXT PRIMARY KEY, timestamp TEXT NOT NULL, category TEXT NOT NULL, amount REAL NOT NULL, quantity INTEGER NOT NULL);
            CREATE INDEX IF NOT EXISTS ts_idx ON events(timestamp);
            CREATE TABLE IF NOT EXISTS dead_letters(id INTEGER PRIMARY KEY, raw TEXT NOT NULL, error TEXT NOT NULL);
            ''')
    def connect(self):return sqlite3.connect(self.path,timeout=10)
    def ingest(self,raw):
        try:
            event=Event.model_validate(raw)
            if event.timestamp.tzinfo is None:raise ValueError('Timestamp must include a timezone')
            ts=event.timestamp.astimezone(timezone.utc).isoformat()
            with self.connect() as c:
                cur=c.execute('INSERT OR IGNORE INTO events VALUES(?,?,?,?,?)',(event.id,ts,event.category.strip().lower(),event.amount,event.quantity))
                return 'inserted' if cur.rowcount else 'duplicate'
        except (ValidationError,ValueError) as e:
            with self.connect() as c:c.execute('INSERT INTO dead_letters(raw,error) VALUES (?,?)',(json.dumps(raw,default=str)[:10000],str(e)[:1000]))
            return 'invalid'
    def analytics(self):
        with self.connect() as c:
            rows=c.execute('SELECT category,count(*),sum(amount*quantity) FROM events GROUP BY category ORDER BY category').fetchall()
            return {'categories':[{'category':a,'events':b,'revenue':round(d,2)} for a,b,d in rows],'dead_letters':c.execute('SELECT count(*) FROM dead_letters').fetchone()[0]}
    def stream(self,lines):
        counts={'inserted':0,'duplicate':0,'invalid':0}
        for line in lines:
            if not line.strip():continue
            try:raw=json.loads(line)
            except json.JSONDecodeError:
                with self.connect() as c:c.execute('INSERT INTO dead_letters(raw,error) VALUES (?,?)',(line[:10000],'invalid JSON'))
                counts['invalid']+=1;continue
            counts[self.ingest(raw)]+=1
        return counts

def create_app(path):
    pipe=Pipeline(path)
    api=FastAPI(title='Streaming Data Pipeline')
    @api.post('/events')
    def ingest(body:list[dict]):
        if len(body)>5000:raise HTTPException(413,'Batch limit: 5000 events')
        counts={'inserted':0,'duplicate':0,'invalid':0}
        for event in body:counts[pipe.ingest(event)]+=1
        return counts
    @api.get('/analytics')
    def analytics():return pipe.analytics()
    return api

app=create_app(os.getenv('PIPELINE_DB','pipeline.db'))
if __name__=='__main__':
    import argparse,sys
    parser=argparse.ArgumentParser()
    parser.add_argument('--file',default='-')
    parser.add_argument('--db',default=os.getenv('PIPELINE_DB','pipeline.db'))
    args=parser.parse_args()
    pipeline=Pipeline(args.db)
    if args.file=='-':print(json.dumps(pipeline.stream(sys.stdin)))
    else:
        with open(args.file,encoding='utf8') as handle:print(json.dumps(pipeline.stream(handle)))
    print(json.dumps(pipeline.analytics(),indent=2))
