import socket
for h,p in [("64.34.80.31",5432),("152.236.10.127",22),("152.236.5.22",22),("152.236.10.127",443),("152.236.5.22",80)]:
    s=socket.socket(); s.settimeout(8)
    try:
        s.connect((h,p)); print(h,p,"OPEN")
    except Exception as e: print(h,p,"FAIL",e)
    finally: s.close()
