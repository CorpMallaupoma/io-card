# Phase 2 — NestJS Monorepo Scaffold Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Crear el monorepo NestJS nativo con `apps/card-issuer`, `apps/card-processor` y `libs/shared` dentro del directorio de proyecto existente `D:\CELUPLAZA\PROYECTO IO YAPE`.

**Architecture:** Se crea el proyecto NestJS con el nombre `card-issuer` en un directorio temporal dentro del padre (`D:\CELUPLAZA`), se agrega `card-processor` como segunda app (esto convierte el proyecto a monorepo automáticamente), se agrega `shared` como library, y finalmente se mueve todo el contenido NestJS al directorio de proyecto existente. Este enfoque evita conflictos con los archivos ya existentes (docker-compose.yml, docs/, .env).

**Tech Stack:** Node.js 20 · NestJS CLI 10+ · TypeScript 5.x · npm · class-validator · class-transformer · kafkajs · @aws-sdk/client-dynamodb · @aws-sdk/lib-dynamodb · nestjs-pino · pino-pretty · uuid

---

## Mapa de archivos

| Archivo | Origen | Acción |
|---------|--------|--------|
| `package.json` | `nest new` | Crear → agregar deps adicionales |
| `tsconfig.json` | `nest new` | Crear → agregar path alias `@shared` |
| `tsconfig.build.json` | `nest new` | Crear, sin modificar |
| `nest-cli.json` | `nest generate app` | Crear automáticamente al monorepo |
| `apps/card-issuer/src/main.ts` | `nest new` → monorepo | Crear, bootstrap mínimo |
| `apps/card-issuer/src/app.module.ts` | `nest new` → monorepo | Crear |
| `apps/card-issuer/tsconfig.app.json` | `nest generate app` | Crear |
| `apps/card-processor/src/main.ts` | `nest generate app` | Crear, bootstrap mínimo |
| `apps/card-processor/src/app.module.ts` | `nest generate app` | Crear |
| `apps/card-processor/tsconfig.app.json` | `nest generate app` | Crear |
| `libs/shared/src/index.ts` | `nest generate library` | Crear → vaciar (solo barrel export) |
| `libs/shared/tsconfig.lib.json` | `nest generate library` | Crear |
| `infra/` | manual | Crear directorio vacío para CDK (Phase 6) |
| `.gitignore` | ya existe | Restaurar nuestra versión tras `nest new` |

---

## Task 1: Verificar Node.js, npm y NestJS CLI

**Files:** ninguno (solo verificación)

- [ ] **Step 1: Verificar Node.js ≥ 20**

```powershell
node --version    # Debe mostrar v20.x.x o superior — requerido por el spec
npm --version     # Verifica que npm está disponible junto con Node
```

Expected: `v20.x.x` o superior. Si es menor, instalar desde https://nodejs.org

- [ ] **Step 2: Instalar NestJS CLI globalmente**

```powershell
# Instala el CLI de NestJS globalmente para usar comandos nest en cualquier directorio
npm install -g @nestjs/cli
```

- [ ] **Step 3: Verificar instalación del CLI**

```powershell
nest --version    # Confirma que el CLI de NestJS está instalado y muestra su versión
```

Expected: `10.x.x` o superior.

---

## Task 2: Crear proyecto NestJS `card-issuer` en directorio temporal

**Files:**
- Create (temp): `D:\CELUPLAZA\card-issuer\` (directorio temporal de trabajo)

- [ ] **Step 1: Crear el proyecto NestJS desde el directorio padre**

```powershell
# Navega al directorio padre (un nivel arriba del proyecto)
cd "D:\CELUPLAZA"

# Crea un nuevo proyecto NestJS llamado 'card-issuer'
# --skip-git: no inicializa un nuevo repo git (ya tenemos uno)
# --package-manager npm: usa npm sin preguntar interactivamente
# --strict: habilita modo estricto de TypeScript (buenas prácticas)
nest new card-issuer --skip-git --package-manager npm --strict
```

Expected: carpeta `D:\CELUPLAZA\card-issuer\` creada con estructura NestJS estándar.

- [ ] **Step 2: Verificar estructura generada**

```powershell
# Lista la estructura del proyecto recién creado
ls "D:\CELUPLAZA\card-issuer"
```

Expected: ver `src/`, `test/`, `package.json`, `tsconfig.json`, `nest-cli.json`.

---

## Task 3: Convertir a monorepo y agregar card-processor + shared lib

**Files:**
- Create (temp): `D:\CELUPLAZA\card-issuer\apps\card-issuer\` (nest mueve src/ aquí)
- Create (temp): `D:\CELUPLAZA\card-issuer\apps\card-processor\`
- Create (temp): `D:\CELUPLAZA\card-issuer\libs\shared\`

- [ ] **Step 1: Agregar la app `card-processor` (convierte a monorepo)**

```powershell
# Entra al proyecto recién creado
cd "D:\CELUPLAZA\card-issuer"

# Agrega card-processor como segunda app
# Este comando convierte automáticamente el proyecto a monorepo:
# - mueve src/ → apps/card-issuer/src/
# - crea apps/card-processor/src/
# - actualiza nest-cli.json con la configuración de monorepo
nest generate app card-processor
```

Expected: carpeta `apps/` con `card-issuer/` y `card-processor/`, `nest-cli.json` actualizado.

- [ ] **Step 2: Verificar estructura monorepo**

```powershell
# Muestra la estructura apps/ para confirmar que card-issuer y card-processor existen
ls "D:\CELUPLAZA\card-issuer\apps"
```

Expected: `card-issuer/` y `card-processor/`

- [ ] **Step 3: Agregar la librería `shared`**

```powershell
# Crea la librería compartida en libs/shared/
# Esta lib contendrá DTOs, eventos CloudEvents, entidades DynamoDB
# --no-spec: no genera archivos de test para la librería (son contratos, no lógica)
nest generate library shared --no-spec
```

Expected: carpeta `libs/shared/` creada, `tsconfig.json` actualizado con path alias `@app/shared`.

- [ ] **Step 4: Verificar estructura completa**

```powershell
# Muestra árbol completo del monorepo generado
ls "D:\CELUPLAZA\card-issuer\libs"   # Debe mostrar shared/
ls "D:\CELUPLAZA\card-issuer"        # Muestra apps/, libs/, package.json, nest-cli.json, tsconfig.json
```

---

## Task 4: Mover contenido NestJS al directorio del proyecto

**Files:**
- Move: `D:\CELUPLAZA\card-issuer\apps\` → `D:\CELUPLAZA\PROYECTO IO YAPE\apps\`
- Move: `D:\CELUPLAZA\card-issuer\libs\` → `D:\CELUPLAZA\PROYECTO IO YAPE\libs\`
- Move: `D:\CELUPLAZA\card-issuer\package.json` → `D:\CELUPLAZA\PROYECTO IO YAPE\package.json`
- Move: `D:\CELUPLAZA\card-issuer\tsconfig.json` → `D:\CELUPLAZA\PROYECTO IO YAPE\tsconfig.json`
- Move: `D:\CELUPLAZA\card-issuer\tsconfig.build.json` → `D:\CELUPLAZA\PROYECTO IO YAPE\tsconfig.build.json`
- Move: `D:\CELUPLAZA\card-issuer\nest-cli.json` → `D:\CELUPLAZA\PROYECTO IO YAPE\nest-cli.json`
- Restore: `D:\CELUPLAZA\PROYECTO IO YAPE\.gitignore` (el nest new puede haberlo modificado)

- [ ] **Step 1: Copiar apps/, libs/ y archivos de config al proyecto**

```powershell
$src = "D:\CELUPLAZA\card-issuer"        # Directorio temporal con el monorepo
$dst = "D:\CELUPLAZA\PROYECTO IO YAPE"  # Directorio final del proyecto

# Copia apps/ con toda su estructura al directorio del proyecto
Copy-Item "$src\apps" "$dst\apps" -Recurse -Force

# Copia libs/ con toda su estructura al directorio del proyecto
Copy-Item "$src\libs" "$dst\libs" -Recurse -Force

# Copia los archivos de configuración raíz de NestJS
Copy-Item "$src\package.json"        "$dst\package.json"        -Force
Copy-Item "$src\tsconfig.json"       "$dst\tsconfig.json"       -Force
Copy-Item "$src\tsconfig.build.json" "$dst\tsconfig.build.json" -Force
Copy-Item "$src\nest-cli.json"       "$dst\nest-cli.json"       -Force
```

- [ ] **Step 2: Restaurar nuestro .gitignore**

El `nest new` puede haber generado un `.gitignore` diferente. Restauramos el nuestro (ya fue commiteado en git):

```powershell
# Restaura el .gitignore desde el último commit de git (el que creamos en Phase 1)
cd "D:\CELUPLAZA\PROYECTO IO YAPE"
git checkout HEAD -- .gitignore    # Recupera la versión commiteada de .gitignore
```

- [ ] **Step 3: Eliminar directorio temporal**

```powershell
# Elimina el directorio temporal (ya copiamos todo lo que necesitamos)
Remove-Item "D:\CELUPLAZA\card-issuer" -Recurse -Force
```

- [ ] **Step 4: Verificar estructura final del proyecto**

```powershell
# Lista la raíz del proyecto para confirmar todos los archivos están presentes
ls "D:\CELUPLAZA\PROYECTO IO YAPE"
```

Expected: ver `apps/`, `libs/`, `docs/`, `docker-compose.yml`, `package.json`, `tsconfig.json`, `nest-cli.json`, `.gitignore`, `.env`, `.env.example`.

---

## Task 5: Configurar tsconfig.json con path alias @shared

**Files:**
- Modify: `D:\CELUPLAZA\PROYECTO IO YAPE\tsconfig.json`

El `nest generate library shared` genera el alias como `@app/shared`. Lo cambiamos a `@shared` para que coincida con el diseño del spec.

- [ ] **Step 1: Leer el tsconfig.json actual**

```powershell
# Muestra el contenido del tsconfig.json generado por NestJS
Get-Content "D:\CELUPLAZA\PROYECTO IO YAPE\tsconfig.json"
```

- [ ] **Step 2: Reemplazar tsconfig.json con la versión correcta**

Sobreescribir `D:\CELUPLAZA\PROYECTO IO YAPE\tsconfig.json` con:

```json
{
  "compilerOptions": {
    "module": "commonjs",
    "declaration": true,
    "removeComments": true,
    "emitDecoratorMetadata": true,
    "experimentalDecorators": true,
    "allowSyntheticDefaultImports": true,
    "target": "ES2021",
    "sourceMap": true,
    "outDir": "./dist",
    "baseUrl": "./",
    "incremental": true,
    "skipLibCheck": true,
    "strictNullChecks": false,
    "noImplicitAny": false,
    "strictBindCallApply": false,
    "forceConsistentCasingInFileNames": false,
    "noFallthroughCasesInSwitch": false,
    "paths": {
      "@shared": ["libs/shared/src/index"],
      "@shared/*": ["libs/shared/src/*"]
    }
  }
}
```

- [ ] **Step 3: Actualizar nest-cli.json para reflejar el alias correcto**

Sobreescribir `D:\CELUPLAZA\PROYECTO IO YAPE\nest-cli.json` con:

```json
{
  "$schema": "https://json.schemastore.org/nest-cli",
  "collection": "@nestjs/schematics",
  "sourceRoot": "apps/card-issuer/src",
  "monorepo": true,
  "root": "apps/card-issuer",
  "compilerOptions": {
    "webpack": false,
    "tsConfigPath": "apps/card-issuer/tsconfig.app.json"
  },
  "projects": {
    "card-issuer": {
      "type": "application",
      "root": "apps/card-issuer",
      "entryFile": "main",
      "sourceRoot": "apps/card-issuer/src",
      "compilerOptions": {
        "tsConfigPath": "apps/card-issuer/tsconfig.app.json"
      }
    },
    "card-processor": {
      "type": "application",
      "root": "apps/card-processor",
      "entryFile": "main",
      "sourceRoot": "apps/card-processor/src",
      "compilerOptions": {
        "tsConfigPath": "apps/card-processor/tsconfig.app.json"
      }
    },
    "shared": {
      "type": "library",
      "root": "libs/shared",
      "entryFile": "index",
      "sourceRoot": "libs/shared/src",
      "compilerOptions": {
        "tsConfigPath": "libs/shared/tsconfig.lib.json"
      }
    }
  }
}
```

---

## Task 6: Instalar dependencias adicionales y limpiar shared

**Files:**
- Modify: `D:\CELUPLAZA\PROYECTO IO YAPE\package.json` (via npm install)
- Modify: `D:\CELUPLAZA\PROYECTO IO YAPE\libs\shared\src\index.ts` (limpiar exportaciones default de NestJS)

- [ ] **Step 1: Instalar dependencias base (node_modules)**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"

# Instala todas las dependencias del package.json generado por NestJS
npm install
```

- [ ] **Step 2: Instalar dependencias adicionales del proyecto**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"

# Instala dependencias de producción necesarias para el sistema de tarjetas:
npm install `
  @nestjs/config `          # ConfigModule para manejar variables de entorno
  class-validator `         # Decoradores para validar DTOs (@IsString, @IsEmail, etc.)
  class-transformer `       # Transformar objetos planos a instancias de clase
  kafkajs `                 # Cliente Kafka puro (producer y consumer)
  @aws-sdk/client-dynamodb ` # AWS SDK v3 para DynamoDB (operaciones de bajo nivel)
  "@aws-sdk/lib-dynamodb" ` # DocumentClient: trabaja con JS objects en vez de DynamoDB types
  nestjs-pino `             # Logger estructurado JSON integrado con NestJS
  pino-pretty `             # Formatea logs pino de manera legible en desarrollo
  uuid                      # Genera UUIDs v4 para requestId y source del CloudEvent
```

- [ ] **Step 3: Instalar tipos de TypeScript para uuid**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"

# Instala definiciones de tipos TypeScript para uuid como dependencia de desarrollo
npm install --save-dev @types/uuid
```

- [ ] **Step 4: Limpiar libs/shared/src/index.ts**

El archivo generado por NestJS exporta un módulo de ejemplo. Lo limpiamos para dejarlo como barrel vacío listo para Phase 4:

Sobreescribir `D:\CELUPLAZA\PROYECTO IO YAPE\libs\shared\src\index.ts` con:

```typescript
// Shared library barrel export
// DTOs, Events, Entities se agregarán en Phase 4
export {};
```

- [ ] **Step 5: Eliminar archivos de ejemplo generados por NestJS en shared**

```powershell
# Elimina el módulo de ejemplo que NestJS genera en la librería (no lo necesitamos)
$sharedSrc = "D:\CELUPLAZA\PROYECTO IO YAPE\libs\shared\src"
Remove-Item "$sharedSrc\shared.module.ts"  -ErrorAction SilentlyContinue  # Módulo de ejemplo
Remove-Item "$sharedSrc\shared.service.ts" -ErrorAction SilentlyContinue  # Servicio de ejemplo
```

---

## Task 7: Crear directorio infra/ y verificar build

**Files:**
- Create: `D:\CELUPLAZA\PROYECTO IO YAPE\infra\.gitkeep`
- Verify: build de ambas apps compila sin errores

- [ ] **Step 1: Crear directorio infra/ con .gitkeep**

```powershell
# Crea el directorio infra/ que contendrá el AWS CDK en Phase 6
New-Item -ItemType Directory -Force -Path "D:\CELUPLAZA\PROYECTO IO YAPE\infra"

# .gitkeep permite commitear un directorio vacío en git (git no trackea directorios vacíos)
New-Item -ItemType File -Path "D:\CELUPLAZA\PROYECTO IO YAPE\infra\.gitkeep"
```

- [ ] **Step 2: Compilar card-issuer para verificar que no hay errores TypeScript**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"

# Compila el proyecto card-issuer usando el tsconfig específico de la app
# --project: usa el tsconfig de card-issuer que extiende el root tsconfig.json
npx tsc --project apps/card-issuer/tsconfig.app.json --noEmit   # --noEmit: solo chequea tipos, no genera archivos
```

Expected: sin output (sin errores). Si hay errores de tipos, investigar antes de continuar.

- [ ] **Step 3: Compilar card-processor para verificar**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"

# Compila card-processor para verificar que su tsconfig también es válido
npx tsc --project apps/card-processor/tsconfig.app.json --noEmit
```

Expected: sin output (sin errores).

- [ ] **Step 4: Arrancar card-issuer en modo dev y verificar que levanta**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"

# Arranca card-issuer en modo desarrollo con hot-reload
# nest start --watch: reconstruye automáticamente cuando cambia un archivo
nest start card-issuer --watch
```

Expected en consola:
```
[Nest] LOG [NestFactory] Starting Nest application...
[Nest] LOG [NestApplication] Nest application successfully started
```

Presionar `Ctrl+C` para detener.

- [ ] **Step 5: Verificar que card-processor también arranca**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"

# Arranca card-processor en modo desarrollo
nest start card-processor --watch
```

Expected: misma salida que card-issuer. Presionar `Ctrl+C` para detener.

- [ ] **Step 6: Commit de la fase completa**

```powershell
cd "D:\CELUPLAZA\PROYECTO IO YAPE"

# Agrega todos los archivos NestJS generados al staging area
git add apps/ libs/ infra/ package.json package-lock.json tsconfig.json tsconfig.build.json nest-cli.json

# Commit de Phase 2 completa
git commit -m "feat(scaffold): nestjs monorepo with card-issuer, card-processor and shared lib"
```

---

## Resumen de la Fase 2

Al completar esta fase tendrás:

| Elemento | Ubicación | Estado |
|----------|-----------|--------|
| Monorepo NestJS | `D:\CELUPLAZA\PROYECTO IO YAPE` | ✅ Configurado |
| App card-issuer | `apps/card-issuer/` | ✅ Arranca |
| App card-processor | `apps/card-processor/` | ✅ Arranca |
| Librería shared | `libs/shared/` | ✅ Barrel vacío |
| Path alias `@shared` | `tsconfig.json` | ✅ Configurado |
| Dependencias | node_modules/ | ✅ Instaladas |
| Directorio CDK | `infra/` | ✅ Placeholder |

**Siguiente fase:** Fase 3 — card-issuer: endpoint POST /cards/issue, validación con class-validator, check DynamoDB, Kafka produce.
