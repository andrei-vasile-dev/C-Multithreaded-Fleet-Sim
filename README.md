
---

# 🚛 Multithreaded Fleet Management Simulator

> **High-concurrency simulation in C** using POSIX Threads, Semaphores, and Mutexes to orchestrate a fleet of autonomous garbage trucks through a complex logistical cycle.

---

## 🧾 Project Description
This project is a technical simulation of a truck fleet management system. It models the entire lifecycle of a garbage truck: leaving the garage, city-wide collection, bridge crossing (resource contention), unloading at specialized ramps, and maintenance in a service center.

The core of the project focuses on solving **synchronization problems** in a multithreaded environment, ensuring that resources like the two-lane bridge or the unloading ramps are accessed without deadlocks or race conditions.

---

## 🗺️ System Visual Flow

### 📍 Route Sketch
![Truck Route Sketch](Images/route_sketch.png)  
*Note: The diagram above illustrates the logical path from the Garage through the City and the Bridge bottleneck to the Unloading Ramps.*

---

## ⚙️ Key Technical Features

✅ **Advanced Multithreading:** Each truck, ramp, service center, and the garage operates as an independent `pthread`.  
✅ **Resource Synchronization:** 
- **Semaphores (`sem_t`):** Manage the two-lane bridge (limit: 2 trucks) and ramp access.
- **Mutexes (`pthread_mutex_t`):** Protect shared variables and ensure thread-safe state transitions.

✅ **Producer-Consumer Pattern:** A global event queue where threads act as producers of logs, and a dedicated **Supervisor Thread** acts as a consumer to handle thread-safe console output.
✅ **State Machine Logic:** Each truck moves through a complex set of 14 states (from `ST_CAM_IN_GARAJ` to `ST_CAM_DONE`).  
✅ **Stochastic Simulation:** Randomized variables for travel speed, cargo weight, and mechanical failures.

---

## 🏗️ Project Architecture

| Module | Responsibility |
| :--- | :--- |
| **Truck Threads** | Executes the main State Machine and movement logic. |
| **Ramp Workers** | Independent threads handling the unloading process and cargo statistics. |
| **Service Worker** | Manages the maintenance queue for broken trucks. |
| **Supervisor** | Centralized, thread-safe logging system using an event buffer. |
| **Garage Controller** | Manages daily schedules and initial truck deployment. |

---

## 🗄️ Synchronization Primitives

The project effectively utilizes several synchronization mechanisms:
*   `sem_pod`: A counting semaphore initialized to **2** (representing the bridge lanes).
*   `mtx_event`: A mutex ensuring that only one thread writes to the log buffer at a time.
*   `sem_evenimente`: A semaphore that notifies the supervisor when new logs are ready.
*   `mtx_state`: Individual mutexes for each truck to prevent inconsistent state reads.

---

## 🚀 Installation and Execution

1.  **Compiler:** Requires a C compiler with `pthread` support (e.g., GCC).
2.  **Compilation:**
    ```bash
    gcc -o fleet_sim main.c -lpthread -lm
    ```
3.  **Run:**
    ```bash
    ./fleet_sim
    ```

---

## 🛠️ Tech Stack
- **Language:** C
- **Libraries:** `pthread.h`, `semaphore.h`, `time.h`, `math.h`
- **Concepts:** Multithreading, Mutexes, Semaphores, State Machines, Thread Safety, Buffer Management.

---
