# Los Cumpas (Argomedo 455)

Razón social: Minimarket AZH SpA · RUT 77.091.283-0 (Marín es otra empresa: no copiar sus datos).

Mensajes de pedido a proveedores: empezar con "Hola, buenas tardes. Por favor, quisiera solicitar:" (saludo según la hora) y siempre incluir razón social, RUT y fecha.

App web (PWA) del minimarket Los Cumpas: misma base que la app de Marín 376, con diferencias propias (proveedor principal y sector en Recepción, "También pedir a", etc.).

## Publicación y servidor
- GitHub Pages publica sola al fusionar en main. Subir `APP_VERSION` en cada cambio de la app.
- `index.html` es la app; `worker.js` es el servidor, que corre en Supabase (función `argomedo-api`, esquema `argomedo455`).
- Muchos cambios se piden "igual que en Marín" (repo `Pedidos-Mar-n-`): revisar las diferencias antes de copiar código.

## Cómo probar
- Sintaxis: extraer cada `<script>` de `index.html` y compilarlo con `new Function`; `node --check worker.js`.
- Navegador: Playwright (ya instalado) con `file://.../index.html` y `page.route` para simular `*workers.dev*` y `*supabase.co*`. `DB.items` viene vacío: crear productos de prueba en el test.
## Reglas de trabajo
- Responder en español y corto. El dueño trabaja solo desde el celular.
- Todo cambio va en la rama de trabajo → PR → fusión squash a main.
- Antes de abrir cada PR: `git fetch origin main` y fusionar o rebasar `origin/main` en la rama de trabajo; revisar con `git diff origin/main --stat` que solo salgan los archivos propios. Nunca fusionar un PR desde una rama desactualizada: puede borrar cambios recientes de otras sesiones (pasó el 30-nov en Pedidos-Mar-n-).
- Proponer el flujo antes de una función grande. Preguntar antes de cambiar precios de venta.
- Nunca pedir ni escribir claves o tokens en el chat ni en el código; los secretos viven en el Vault de Supabase o en los ajustes del entorno.
- No poner nombres de modelos de IA en commits, PR ni código.
- Mantener todo en planes gratuitos; avisar si algo se acerca a un límite (Supabase Free: 2 s de CPU por petición, 500k invocaciones/mes, 5 GB de salida/mes).

## Director y ejecutores
- El modelo principal es el **director**: entiende el pedido, planifica, decide y revisa.
- Delega solo tareas grandes e independientes:
  - `ejecutor` (Sonnet): edita, prueba y deja el cambio listo.
  - `buscador` (Haiku): encuentra código o datos, solo lectura.
- Cada encargo lleva: qué hacer, en qué archivos, cómo comprobar que quedó bien y el contexto necesario (el agente no ve la conversación).
- Tareas independientes en paralelo; las dependientes, una tras otra.
- Cambios chicos los hace el director directamente.
- El director nunca da por bueno un resultado sin revisarlo, y es quien hace el PR y la fusión.
