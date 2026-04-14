from airflow.decorators import dag, task
from airflow.utils.email import send_email
from datetime import datetime, timedelta

# ตัวแปรสำหรับอีเมลผู้รับ
RECEIVER_EMAIL = "ใส่อีเมลที่คุณต้องการให้ส่งไปหา@domain.com"

# ==========================================
# 1. ฟังก์ชัน Callbacks สำหรับส่ง Email
# ==========================================
def on_failure_callback_fn(context):
    """ฟังก์ชันนี้จะทำงานอัตโนมัติเมื่อมี Task ใดๆ พัง (Failed)"""
    
    ti = context.get('task_instance') # ดึงข้อมูลของ Task ที่กำลังทำงาน
    exception = context.get('exception') # ดึง Error Message ออกมา
    
    subject = f"❌ [Airflow Alert] DAG Failed: {ti.dag_id}"
    html_content = f"""
    <h2 style="color: red;">พบข้อผิดพลาดในการทำงาน!</h2>
    <ul>
        <li><b>ชื่อ DAG (แอป):</b> {ti.dag_id}</li>
        <li><b>ขั้นตอนที่พัง (Task ID):</b> {ti.task_id}</li>
        <li><b>สาเหตุที่พัง (Error):</b> <br><pre>{exception}</pre></li>
        <li><b>เวลาที่เกิดเหตุ:</b> {context.get('execution_date')}</li>
    </ul>
    <p>กรุณาตรวจสอบ Log ในหน้าเว็บ Airflow</p>
    """
    # สั่งส่งอีเมล
    send_email(to=RECEIVER_EMAIL, subject=subject, html_content=html_content)
    print(f"ส่งอีเมลแจ้งเตือนความล้มเหลวไปที่ {RECEIVER_EMAIL} เรียบร้อยแล้ว")

def on_success_callback_fn(context):
    """ฟังก์ชันนี้จะทำงานเมื่อ DAG ทำงานเสร็จสมบูรณ์ทุกขั้นตอน"""
    ti = context.get('task_instance')
    
    subject = f"✅ [Airflow Alert] DAG Success: {ti.dag_id}"
    html_content = f"""
    <h2 style="color: green;">การทำงานเสร็จสมบูรณ์</h2>
    <p>DAG <b>{ti.dag_id}</b> ประจำวันที่ {context.get('execution_date')} ทำงานผ่านทุกขั้นตอนเรียบร้อยแล้วครับ!</p>
    """
    send_email(to=RECEIVER_EMAIL, subject=subject, html_content=html_content)

# ==========================================
# 2. ตั้งค่าเริ่มต้นให้ทุก Task (Default Arguments)
# ==========================================
default_args = {
    'owner': 'sarayut', # ชื่อเจ้าของงาน
    'retries': 0, # ถ้าพังให้ลองใหม่กี่ครั้ง (ตั้ง 0 เพื่อให้พังแล้วส่งเมล์เลย)
    'on_failure_callback': on_failure_callback_fn, # บอกว่าถ้าพัง ให้เรียกฟังก์ชันนี้
}

# ==========================================
# 3. กำหนดตัว DAG (ตัวแอปพลิเคชันหลัก)
# ==========================================
@dag(
    dag_id='tutorial_etl_with_email',
    default_args=default_args,
    description='แอปแรกของผม: ทดลองการแจ้งเตือนอีเมลเมื่อพังและสำเร็จ',
    schedule_interval='@daily', # ให้รันทุกวัน
    start_date=datetime(2023, 1, 1), # วันที่เริ่มรันย้อนหลัง
    catchup=False, # ไม่ต้องรันย้อนหลังตั้งแต่อดีตแบบรัวๆ
    on_success_callback=on_success_callback_fn, # ถ้าสำเร็จทั้ง DAG ให้เรียกฟังก์ชันนี้
    tags=['tutorial', 'beginner']
)
def my_etl_workflow():

    # Task ที่ 1: ดึงข้อมูล (จำลอง)
    @task()
    def extract_data():
        print("กำลังดึงข้อมูลยอดขายจาก Database...")
        return {"sales": 5000, "status": "ok"} # ส่งข้อมูลไป Task ถัดไปได้

    # Task ที่ 2: ประมวลผล (เราจะทำให้มันพังเพื่อดู Email)
    @task()
    def process_data(data):
        print(f"ได้รับข้อมูล: {data}")
        print("กำลังทำความสะอาดข้อมูล...")
        
        # สมมุติว่าเกิดบั๊ก ข้อมูลมาผิดฟอร์แมต (เราจงใจเขียนให้พัง)
        # สิ่งนี้จะ trigger ฟังก์ชัน on_failure_callback_fn ทันที!
        raise ValueError("ข้อมูลที่รับมาไฟล์พัง! (Simulated Error สำหรับทดสอบ Email)")
        
        return data

    # Task ที่ 3: บันทึกข้อมูล
    @task()
    def save_data(data):
        print("กำลังบันทึกข้อมูลลง Data Warehouse...")
        print("เสร็จสมบูรณ์!")

    # ==========================================
    # 4. กำหนดลำดับการทำงาน (Dependencies)
    # ==========================================
    extracted = extract_data()
    processed = process_data(extracted)
    save_data(processed)

# สร้างตัวแปรมารับ DAG เพื่อให้ระบบ Airflow มองเห็น
my_dag = my_etl_workflow()