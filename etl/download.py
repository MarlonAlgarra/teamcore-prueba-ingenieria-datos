import requests
import os
from urllib.parse import urlparse, parse_qs, urlunparse, urlencode
from typing import Optional # Importación necesaria para el tipado

def get_direct_dropbox_url(url: str) -> str:
    """
    Convierte una URL compartida de Dropbox a una URL de descarga directa
    reemplazando o añadiendo el parámetro 'dl=1'.
    """
    try:
        # 1. Parsear la URL para obtener sus componentes (esquema, netloc, ruta, parámetros, query, fragmento)
        parsed_url = urlparse(url)
        
        # 2. Parsear el componente 'query' (los parámetros después de ?)
        query_params = parse_qs(parsed_url.query)
        
        # 3. Aplicar la lógica de descarga directa:
        # Si 'dl' existe, lo cambiamos a '1'. Si no existe, lo añadimos.
        query_params['dl'] = ['1']
        
        # Opcional, si existe 'raw', lo eliminamos para evitar conflictos
        if 'raw' in query_params:
            del query_params['raw']

        # 4. Reconstruir la query con los parámetros modificados
        new_query = urlencode(query_params, doseq=True)
        
        # 5. Reconstruir la URL completa
        # El componente 'query' es el índice 4
        new_url_components = list(parsed_url)
        new_url_components[4] = new_query
        
        return urlunparse(new_url_components)
    
    except Exception as e:
        print(f"Error al procesar la URL: {e}")
        return url

# NOTA DE CORRECCIÓN: Se usa Optional[str] en lugar de str | None para compatibilidad con Python < 3.10
def download_from_dropbox(url: str, output_path: str) -> Optional[str]:
    """
    Descarga un archivo desde Dropbox y lo guarda localmente.

    Args:
        url: La URL compartida de Dropbox (de archivo).
        output_path: La ruta local donde guardar el archivo.

    Returns:
        La ruta del archivo descargado o None si falla.
    """
    
    # 1. Convertir la URL a formato de descarga directa
    direct_url = get_direct_dropbox_url(url)
    
    # 2. Asegurar que el directorio de destino exista
    try:
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
    except OSError as e:
        print(f"Error al crear directorio '{os.path.dirname(output_path)}': {e}")
        return None

    print(f"Descargando archivo desde: {direct_url} ...")
    
    # 3. Descargar el archivo
    try:
        # Usamos stream=True para manejar archivos grandes eficientemente
        with requests.get(direct_url, stream=True, timeout=30) as r:
            # Lanza un error HTTP si la descarga no fue exitosa (código >= 400)
            r.raise_for_status() 
            
            # Escribir el contenido por bloques
            with open(output_path, "wb") as f:
                for chunk in r.iter_content(chunk_size=8192):
                    if chunk: # Filtrar fragmentos de keep-alive
                        f.write(chunk)

        print(f"✅ Archivo descargado exitosamente en: {output_path}")
        return output_path

    except requests.exceptions.HTTPError as e:
        print(f"❌ Error HTTP al descargar (código {r.status_code}): El enlace podría no ser válido o el archivo no existe.")
        print(f"Detalles del error: {e}")
        return None
    except requests.exceptions.RequestException as e:
        print(f"❌ Error de conexión/solicitud al descargar: {e}")
        return None
    except Exception as e:
        print(f"❌ Ocurrió un error inesperado durante la descarga: {e}")
        return None
