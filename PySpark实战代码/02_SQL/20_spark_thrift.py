from pyhive import hive
if __name__ == '__main__':
    conn=hive.Connection(host='node1',port=10000,username='hadoop')
    cursor=conn.cursor()
    cursor.execute('select * from student')
    result=cursor.fetchall()
    print(result)
