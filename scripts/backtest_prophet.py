"""
backtest_prophet.py
Rolling backtest of the Prophet Brent forecast against a naive forecast
(last price repeated). Read only. Results: docs/forecast_test.md

Data: the Price nodes (5 years of Brent BZ=F closes), kept frozen as they were
when the Prophet job was retired, so the numbers can be reproduced.
Prophet is not in requirements.txt (the daily job does not need it):
    pip install prophet
Run from project root:  python scripts/backtest_prophet.py
"""
import os, logging, warnings
import pandas as pd, numpy as np
from dotenv import load_dotenv
from neo4j import GraphDatabase
from prophet import Prophet
logging.getLogger("cmdstanpy").setLevel(logging.ERROR); logging.getLogger("prophet").setLevel(logging.ERROR); warnings.filterwarnings("ignore")
load_dotenv(".env")
d=GraphDatabase.driver(os.getenv("NEO4J_URI"),auth=(os.getenv("NEO4J_USERNAME"),os.getenv("NEO4J_PASSWORD")))
with d.session() as s:
    df=pd.DataFrame(s.run("MATCH (p:Price) RETURN p.date AS ds, p.price AS y ORDER BY ds").data())
d.close()
df["ds"]=pd.to_datetime(df["ds"]); df=df.dropna()
def fit(train):
    m=Prophet(daily_seasonality=False,weekly_seasonality=True,yearly_seasonality=True,changepoint_prior_scale=0.05,interval_width=0.8)
    m.fit(train); return m
m=fit(df)
last=df.iloc[-1]
comp=m.predict(df.tail(1))[["ds","trend","yearly","weekly","yhat"]]
print("last actual", last.y, "\n", comp.round(2).to_string(index=False))
fut=m.predict(m.make_future_dataframe(periods=90,freq="B",include_history=False))
print("forecast day1 trend/yearly/yhat:", fut[["trend","yearly","yhat"]].iloc[0].round(2).tolist(), " day90:", fut[["trend","yearly","yhat"]].iloc[-1].round(2).tolist())
# backtest: 8 origins, 90 business days ahead
res=[]
for k in range(8):
    cut=len(df)-90-1-k*60
    train,test=df.iloc[:cut],df.iloc[cut:cut+90]
    f=fit(train).predict(test[["ds"]])
    naive=np.full(len(test),train.y.iloc[-1])
    res.append((str(train.ds.iloc[-1].date()), np.abs(f.yhat.values-test.y.values).mean(), np.abs(naive-test.y.values).mean(),
                ((test.y.values>=f.yhat_lower.values)&(test.y.values<=f.yhat_upper.values)).mean()))
r=pd.DataFrame(res,columns=["origin","prophet_MAE","last_price_MAE","in_80pct_band"]); print(r.round(2).to_string(index=False))
print("mean", r[["prophet_MAE","last_price_MAE","in_80pct_band"]].mean().round(2).to_dict())
