import os
import shutil
from pathlib import Path
from prefect import task, flow

CARPETA_ORIGEN = Path("./Organizar")


CARPETA_DESTINO = Path("./Organizado")

CATEGORIAS = {
    "Imágenes": [".jpg", ".jpeg", ".png", ".gif", ".bmp"],
    "Documentos": [".pdf", ".docx", ".txt", ".xlsx", ".pptx"],
    "Música": [".mp3", ".wav", ".aac"],
    "Videos": [".mov", ".mp4", ".avi", ".mkv"],
    "Comprimidos": [".zip", ".rar", ".gz"],
    "Otros": [] # Para todo lo que no coincida
}

@task(log_prints=True)
def crear_carpetas_destino(ruta_destino: Path, categorias: dict):
    """
    Asegura que todas las carpetas de categoría existan en el destino.
    Si no existen, las crea.
    """
    print("Verificando y creando carpetas de destino si es necesario...")
    for categoria in categorias:
        (ruta_destino / categoria).mkdir(exist_ok=True)
    print("Carpetas de destino listas.")

@task(log_prints=True)
def organizar_archivo(archivo: Path, origen: Path, destino: Path, categorias: dict):
    """
    Mueve un único archivo a la carpeta de categoría correspondiente.
    """
    extension = archivo.suffix.lower()
    categoria_destino = "Otros" # Categoría por defecto

    for categoria, extensiones in categorias.items():
        if extension in extensiones:
            categoria_destino = categoria
            break
    
    carpeta_final = destino / categoria_destino
    ruta_final_archivo = carpeta_final / archivo.name

    print(f"Moviendo '{archivo.name}' a la carpeta '{categoria_destino}'...")
    shutil.move(str(archivo), str(ruta_final_archivo))

@flow(name="Flujo Organizador de Archivos")
def flujo_organizador():
    """
    Orquesta el proceso completo de organización de archivos.
    """
    print("🚀 Iniciando el flujo de organización de archivos...")
    
    # 1. Asegura que las carpetas de destino existan
    crear_carpetas_destino(CARPETA_DESTINO, CATEGORIAS)
    
    # 2. Obtiene la lista de archivos a organizar (ignorando carpetas)
    archivos_a_mover = [f for f in CARPETA_ORIGEN.iterdir() if f.is_file()]
    
    if not archivos_a_mover:
        print("✅ No hay archivos para organizar en la carpeta de origen.")
        return

    print(f"Se encontraron {len(archivos_a_mover)} archivos para organizar.")

    # 3. Organiza cada archivo
    for archivo_path in archivos_a_mover:
        organizar_archivo(archivo_path, CARPETA_ORIGEN, CARPETA_DESTINO, CATEGORIAS)
    
    print("🎉 ¡Flujo completado! Todos los archivos han sido organizados.")

# --- Punto de entrada para ejecutar el flujo ---
if __name__ == "__main__":
    flujo_organizador()