@echo off
REM Usage example:
REM run.bat --dataset_A data\dataset_A.parquet --dataset_B data\dataset_B.parquet --output data\output --top_x 10

REM First argument is Hadoop home path
set HADOOP_HOME=C:\Program Files\Spark\spark-3.3.0-bin-hadoop3\hadoop
set PATH=%HADOOP_HOME%\bin;%PATH%

REM Detect Python from active virtual environment or system Python
if defined VIRTUAL_ENV (
    echo [INFO] Detected virtual environment: %VIRTUAL_ENV%
    set PYSPARK_PYTHON=%VIRTUAL_ENV%\bin\python.exe
    set PYSPARK_DRIVER_PYTHON=%VIRTUAL_ENV%\bin\python.exe
) else if defined CONDA_PREFIX (
    echo [INFO] Detected conda environment: %CONDA_PREFIX%
    set PYSPARK_PYTHON=%CONDA_PREFIX%\python.exe
    set PYSPARK_DRIVER_PYTHON=%CONDA_PREFIX%\python.exe
) else (
    echo [INFO] No virtual environment detected, using system Python
    set PYSPARK_PYTHON=python
    set PYSPARK_DRIVER_PYTHON=python
)

echo.
echo ============================================================
echo PySpark Job Configuration
echo ============================================================
echo Hadoop Home:   %HADOOP_HOME%
echo Python Path:   %PYSPARK_PYTHON%
echo Driver Python: %PYSPARK_DRIVER_PYTHON%
echo ============================================================
echo.

REM Run PySpark job with py-files to distribute custom modules
spark-submit ^
    --master local[*] ^
    --py-files src\rdd_processing.py,src\spark_context.py,src\utils.py ^
    src\main.py %*

if errorlevel 1 (
    echo.
    echo [ERROR] Spark job failed with error code %errorlevel%
    pause
    exit /b %errorlevel%
)

echo.
echo [SUCCESS] Spark job completed successfully!
pause