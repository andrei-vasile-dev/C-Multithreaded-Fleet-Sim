#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <time.h>
#include <math.h>
#include <pthread.h>
#include <semaphore.h>


#define MAX_EVENTS 1000

int is_done = 0;

time_t prg_start = 0;
int dist_garaj_oras = 5;
int dist_rampa_garaj = 7;
double lungime_pod = 0.3;

int NR_CAMIOANE;
int cantar_rampa1 = 0, cantar_rampa2 = 0;

// declararea semafoarelor
sem_t sem_pod; //semafor pentru podul cu doua benzi
sem_t sem_rampa1; //semafoar pentru rampa1
sem_t sem_rampa2; //semafor pentru rampa2
sem_t sem_service; //semafor care spune daca service-ul este liber
sem_t sem_evenimente; //cate evenimente sunt disponibile


// stari camioane
enum {
  ST_CAM_IN_GARAJ,     // in garaj
  ST_CAM_OUT_GARAJ,    // plecat din garaj
  ST_CAM_IN_SERVICE,   // la reparat in service
  ST_CAM_IN_ORAS,      // in oras la colectat
  ST_CAM_OUT_ORAS,     // iesit din oras
  ST_CAM_SEMAF1,       // ajuns la semafor1 pod
  ST_CAM_SEMAF2,       // ajuns la semafor2 pod
  ST_CAM_SEMAF3,       // ajuns la semafor3 pod
  ST_CAM_POD,          // ajuns pe pod
  ST_CAM_RAMPA1,       // ajuns la rampa1
  ST_CAM_RAMPA2,       // ajuns la rampa2
  ST_CAM_TO_GARAJ,
  ST_CAM_DRUM_SPRE_GARAJ, // in drum spre garaj
  ST_CAM_DONE
};


// initializare camion
typedef struct {
  int id;
  char nume[20];

  char ora_start[6];       // ex. 08:00 - ora de iesire din garaj
  int  ora_max_delay;      // ex. 4 - poate intirzia iesirea din garaj cu max 4 minute (random 0..4 min)

  int  vit_spre_oras;
  int  vit_spre_oras_var;
  int  vit_in_oras;
  int  vit_in_oras_var;
  int vit_spre_garaj;
  int vit_spre_garaj_var;
  int ora_min_out_garaj;
  char ora_str_out_garaj[6];
  char ora_str_in_garaj[6];
  int ora_min_in_oras;
  sem_t sem_service_done; //semafor pentru service
  sem_t sem_rampa_done; //semafor pentru finalizarea descarcarii de gunoi la rampa
  int numar_cicluri;
  int tocmai_reparat;
  int a_fost_pe_traseu; //variabila folosita pentru a nu detecta camionul defect inainte de a fi apucat sa faca vreo cursa
  int state;
  pthread_mutex_t mtx_state;
} init_cam;

typedef struct {
  char sursa[20];
  char mesaj [100];
} event_t;


//declaram coada de evenimente (ca o zona buffer care va fi partajata)
event_t event_queue[MAX_EVENTS];
int ev_head = 0, ev_tail = 0;

init_cam* camion_rampa1 = NULL;
init_cam* camion_rampa2 = NULL;
init_cam* camion_service = NULL; //variabila globala, partajata intre thread-uri. Este necesara protejarea sa cu un mecanism de lock precum mutex

pthread_mutex_t mtx_rampa1; //mutex pentru a proteja variabila comuna a rampei 1
pthread_mutex_t mtx_rampa2; //mutex pentru a proteja variabila comuna a rampei 2
pthread_mutex_t mtx_service; //mutex pentru a proteja variabila comuna care memoreaza camionul de la service
pthread_mutex_t mtx_done; //mutex pentru a proteja variabila is_done, care asigura oprirea thread-urilor
pthread_mutex_t mtx_print; //mutex pentru afisare
pthread_mutex_t mtx_event; //mutex pentru evenimente


//anteturile functiilor
void *func_thrd_cam(void *ptr);
void* func_rampa1(void* arg);
void* func_rampa2(void* arg);
int func_rand(int min, int max);
void* func_service(void* arg);
void* func_garaj(void* arg);
void* func_supervizor(void *arg);


int main()
{
  printf("Introduceti numarul de camioane: ");
  scanf("%d", &NR_CAMIOANE);

  //declaram tablourile so variabilele
  init_cam camioane[NR_CAMIOANE];
  pthread_t thrd_cam[NR_CAMIOANE];
  int ret_cam[NR_CAMIOANE];
  int ret_thrd_service, ret_thrd_rampa1;
  int ret_thrd_rampa2, ret_thrd_garaj, ret_thrd_supervisor;


  pthread_t thr_garaj; // pentru thread-ul garaj
  pthread_t thr_service; //pentru thread-ul service
  pthread_t thrmp1; // pentru thread-ul rampa1
  pthread_t thrmp2; // pentru thread-ul rampa2
  pthread_t thr_supervisor; //pentru thread-ul care va superviza si va afisa log-urile


  //initializarea semaforului pentru a afla cate evenimente sunt disponibile
  sem_init(&sem_evenimente, 0, 0);
  //initializarea semaforului pentru pod
  sem_init(&sem_pod, 0, 2); // 0 - semafor partajat intre thread-uri, 2 - valoare initiala (pod cu doua benzi)
  //initializarea semafoarelor rampelor
  sem_init(&sem_rampa1, 0, 1);
  sem_init(&sem_rampa2, 0, 1);
  // initializam semafoarelor pentru descarcarea camioanelor la rampa si pentru service
  for (int i=0;i<NR_CAMIOANE;i++) {
    sem_init(&camioane[i].sem_rampa_done, 0, 0);
    sem_init(&camioane[i].sem_service_done, 0, 0);
  }
  //initializarea semaforului pentru service
  sem_init(&sem_service, 0, 1);

  //initializam mutex-ul pentru is_done
  if (pthread_mutex_init(&mtx_done, NULL) != 0) {
    perror("mutex done init");
    exit(1);
  }

  //initializam mutex-ul pentru evenimente
  if (pthread_mutex_init(&mtx_event, NULL) != 0) {
    perror("mutex event init");
    exit(1);
  }
  //initializam mutex-ul pentru service
  if (pthread_mutex_init(&mtx_service, NULL) != 0) {
    perror("mutex service init");
    exit(1);
  }
  //initializarea mutex pentru cele doua rampe de descarcare a gunoiului
  if (pthread_mutex_init(&mtx_rampa1, NULL) != 0) {
    perror("mutex rampa1 init");
    exit(1);
  }
  if (pthread_mutex_init(&mtx_rampa2, NULL) != 0) {
    perror("mutex rampa2 init");
    exit(1);
  }
  //initializam mutex-ul pentru afisare
  if (pthread_mutex_init(&mtx_print, NULL) != 0) {
    perror("mutex print init");
    exit(1);
  }

  // initializare generator numere random
  srandom(time(0));

  // initializare ora pornire program (ca nr. secunde unix)
  prg_start = time(0);

  // confgurarea camioanelor
  for (int k=0; k<NR_CAMIOANE; k++) {
    camioane[k].id = k;
    snprintf(camioane[k].nume, sizeof(camioane[k].nume), "Camion %d", k+1);
    snprintf(camioane[k].ora_start, sizeof(camioane[k].ora_start), "08:%02d", func_rand(0, 10));
    camioane[k].ora_max_delay = func_rand(2, 10);
    camioane[k].vit_spre_oras = func_rand(25, 30);
    camioane[k].vit_spre_oras_var = func_rand(4, 7);
    camioane[k].vit_in_oras   = func_rand(10, 15);
    camioane[k].vit_in_oras_var = func_rand(3, 7);
    camioane[k].vit_spre_garaj   = func_rand(30, 40);
    camioane[k].vit_spre_garaj_var = func_rand(9, 12);;
    camioane[k].numar_cicluri = func_rand(3,5); //camionul va face intre 2 si 5 cicluri
    camioane[k].tocmai_reparat = 0;
    camioane[k].a_fost_pe_traseu = 0;
    camioane[k].state = ST_CAM_IN_GARAJ;
    pthread_mutex_init(&camioane[k].mtx_state, NULL);
  }

  printf("-------------------------------\n");
  printf("Starting threads...\n\n");

  //pornire thread supervizor
  ret_thrd_supervisor = pthread_create(&thr_supervisor, NULL, func_supervizor, NULL);
  if (ret_thrd_supervisor)
  {
    fprintf(stderr,"Error - pthread_create() for thread supervizor return code: %d\n", ret_thrd_garaj);
    exit(EXIT_FAILURE);
  }

  //pornire thread garaj
  ret_thrd_garaj = pthread_create(&thr_garaj, NULL, func_garaj, camioane);
  if (ret_thrd_garaj)
  {
    fprintf(stderr,"Error - pthread_create() for thread garaj return code: %d\n", ret_thrd_garaj);
    exit(EXIT_FAILURE);
  }

  //pornire thread service
  ret_thrd_service = pthread_create(&thr_service, NULL, func_service, NULL);
  if (ret_thrd_service)
  {
    fprintf(stderr,"Error - pthread_create() for thread service return code: %d\n", ret_thrd_service);
    exit(EXIT_FAILURE);
  }

  //pornire thread rampa 1
  ret_thrd_rampa1 = pthread_create(&thrmp1, NULL, func_rampa1, NULL);
  if (ret_thrd_rampa1)
  {
    fprintf(stderr,"Error - pthread_create() for thread rampa1 return code: %d\n", ret_thrd_rampa1);
    exit(EXIT_FAILURE);
  }

  //pornire thread rampa 2
  ret_thrd_rampa2 = pthread_create(&thrmp2, NULL, func_rampa2, NULL);
  if (ret_thrd_rampa2)
  {
    fprintf(stderr,"Error - pthread_create() for thread rampa2 return code: %d\n", ret_thrd_rampa2);
    exit(EXIT_FAILURE);
  }


  // pornire thread-uri camioane
  for (int i = 0; i < NR_CAMIOANE; i++) {
    ret_cam[i] = pthread_create(&thrd_cam[i], NULL,
      func_thrd_cam,
      (void*) &camioane[i]);

    if (ret_cam[i])
    {
      fprintf(stderr,"Error - pthread_create() return code: %d\n", ret_cam[i]);
      exit(EXIT_FAILURE);
    }
  }

  sleep(1);

  //asteptam thread-urile camioanelor sa termine
  for (int i = 0; i < NR_CAMIOANE; i++) {
    pthread_join(thrd_cam[i], NULL);
  }
  printf("\n\nUraaaa, toate camioanele au terminat!\n\n");


  pthread_mutex_lock(&mtx_done);
  is_done = 1; //semnal global de oprire
  pthread_mutex_unlock(&mtx_done);

  //asteptam si celelalte thread-uri
  pthread_join(thrmp1, NULL);
  pthread_join(thrmp2, NULL);
  pthread_join(thr_service, NULL);
  pthread_join(thr_garaj, NULL);


  sem_post(&sem_evenimente); //deblocam semaforul daca a ramas blocat
  pthread_join(thr_supervisor, NULL); //asteptam si supervizorul (el se termina ultimul)

  printf("\n\nProgramul s-a terminat corect. :) \n");


  // ----- DISTRUGERE MUTEX SI SEMAFOARE ----------
  for (int i=0; i<NR_CAMIOANE; i++) {
    pthread_mutex_destroy(&camioane[i].mtx_state);
    sem_destroy(&camioane[i].sem_service_done);
    sem_destroy(&camioane[i].sem_rampa_done);
  }

  pthread_mutex_destroy(&mtx_done);
  pthread_mutex_destroy(&mtx_service);
  pthread_mutex_destroy(&mtx_rampa1);
  pthread_mutex_destroy(&mtx_rampa2);
  pthread_mutex_destroy(&mtx_event);
  pthread_mutex_destroy(&mtx_print);

  sem_destroy(&sem_service);
  sem_destroy(&sem_rampa1);
  sem_destroy(&sem_rampa2);
  sem_destroy(&sem_pod);
  sem_destroy(&sem_evenimente);

  return 0;
}

//functie care intoarce valoarea variabilei id_done, folosind mutex pentru a proteja citirea
int get_done() {
  int val;
  pthread_mutex_lock(&mtx_done);
  val = is_done;
  pthread_mutex_unlock(&mtx_done);
  return val;
}


// functie care intoarce un numar random cu valoare intre min si max
int func_rand(int min, int max)
{
  unsigned long r;
  int rnd;

  r = random();
  r = (max-min+1) * r / (RAND_MAX + 1.0);
  r = r+min;

  rnd = r;
  //printf("func_rand: [%d .. %d] -> %d\n", min, max, rnd);

  return rnd;
}


// functie care intoarce "ora" curenta in minute si string ora:min
int func_ora(char *ora)
{
  time_t prg_now = time(0);

  // cite secunde au trecut de la pornire program
  // 1 sec program => 1 minut camion
  // adaugam ofset pornire program la ora 7:55 = 7*60+55 = 475
  int min_now = prg_now - prg_start + 475;

  sprintf(ora, "%02d:%02d", (int)trunc(min_now/60), min_now%60);

  //printf("func_ora: %dmins = %s\n", min_now, ora);

  return min_now;
}

//functie care pune mesajele de log in coada globala, de unde vor fi preluate si afisate de supervizor
void log_event(const char *sursa, const char *mesaj) {

  pthread_mutex_lock(&mtx_event); //blocam accesul la coada

  event_t *ev = &event_queue[ev_tail % MAX_EVENTS]; //ev_tail = index-ul de scriere, %MAX_EVENTS -> nu depasim niciodata dimensiunea cozii
  //copiem elementele log-ului in coada
  strcpy(ev->sursa, sursa);
  strncpy(ev->mesaj, mesaj, sizeof(ev->mesaj)-1);
  ev->mesaj[sizeof(ev->mesaj)-1] = '\0'; //la sfarsitul mesajului punem caracterul null

  ev_tail++; //am mai adaugat un eventiment in coada

  pthread_mutex_unlock(&mtx_event); //deblocam mutex-ul
  sem_post(&sem_evenimente); //notificam supervizorul ca exista un element NOU in coada
}

//functie pentru thread-ul supervizor (cel care "consuma" coada si afiseaza mesajele de log)
void* func_supervizor(void *arg)
{
  while (1) {
    sem_wait(&sem_evenimente); //asteapta pana apare eveniment nou in coada

    pthread_mutex_lock(&mtx_event);

    if (ev_head >= ev_tail) { //verificam daca coada este goala
      pthread_mutex_unlock(&mtx_event); //eliberam mutex-ul

      // daca programul s-a terminat, iesim
      if (get_done()) {
        //mai verificam ODATA sa nu fi aparut in coada ceva intre timp si sa pierdem acele mesaje
        pthread_mutex_lock(&mtx_event);
        int empty = (ev_head >= ev_tail);
        pthread_mutex_unlock(&mtx_event);

        if (empty) //daca este goala, iesim din while
          break;
      }

      // altfel, continuam sa asteptam
      continue; //ne intoarcem la  sem_wait(&sem_evenimente) si asteptam urmatorul eveniment
    }

    //daca coada nu este goala si exista eveniment:
    event_t ev = event_queue[ev_head % MAX_EVENTS]; //facem o copie locala sa putem elibera mutex-ul
    ev_head++; //avansam cu capul cozii (adica cu partea de unde citim)

    pthread_mutex_unlock(&mtx_event);

    //afisam efectiv mesajul, dar sub mtx_print pentru a preveni amestecarea printf-urilor
    pthread_mutex_lock(&mtx_print);
    printf("[%s] %s\n", ev.sursa, ev.mesaj);
    pthread_mutex_unlock(&mtx_print);
  }

  printf("[SUPERVIZOR] Thread terminat.\n");
  return NULL;
}


//functie pentru thread-ul rampei 1
void* func_rampa1(void* arg) {

  char log1[100], log2[100];
  int tone_gunoi_rmp1; //cantarul rampei 1
  while (!get_done()) {

    pthread_mutex_lock(&mtx_rampa1);//protejam variabila cat citim din ea
    init_cam* cam = camion_rampa1; //preluam camionul
    pthread_mutex_unlock(&mtx_rampa1);

    if (cam != NULL) {
      tone_gunoi_rmp1 = func_rand(6, 10); //simulam "cantarirea" camionului

      snprintf(log1, sizeof(log1),"Descarcare %s (a venit cu %d tone de gunoi)", cam->nume, tone_gunoi_rmp1);
      log_event("RAMPA 1", log1); //trimitem log-ul

      pthread_mutex_lock(&mtx_rampa1);
      cantar_rampa1 += tone_gunoi_rmp1; //incrementam greutatea totala descarcata la aceasta rampa
      pthread_mutex_unlock(&mtx_rampa1);
      sleep(func_rand(3, 6)); //timp random de descarcare

      snprintf(log2, sizeof(log2),"%s descarcat.", cam->nume);
      log_event("RAMPA 1", log2);

      //notificam camionul ca poate continua
      sem_post(&cam->sem_rampa_done);

      pthread_mutex_lock(&mtx_rampa1);
      camion_rampa1 = NULL; // setam camion_rampa1 la NULL, deoarece rampa ramane libera
      pthread_mutex_unlock(&mtx_rampa1);

      //eliberam rampa, poate intra alt camion
      sem_post(&sem_rampa1);

    }
    usleep(100000); //mica pauza pt CPU (0,1 sec), astfel incat sa nu mearga 100% pentru acest thread
  }
  snprintf(log1, sizeof(log1),"In total, la rampa 1 s-au descarcat %d tone de gunoi.", cantar_rampa1);
  log_event("RAMPA 1", log1);
  log_event("RAMPA 1", "Thread terminat.");
  return NULL;
}

//functie pentru thread-ul rampei 2
void* func_rampa2(void* arg) {

  char log1[100], log2[100];
  int tone_gunoi_rmp2;
  while (!get_done()) {

    pthread_mutex_lock(&mtx_rampa2);//protejam variabila cat citim din ea
    init_cam* cam = camion_rampa2;;
    pthread_mutex_unlock(&mtx_rampa2);

    if (cam != NULL) {
      tone_gunoi_rmp2 = func_rand(6, 10);

      snprintf(log1, sizeof(log1),"Descarcare %s (a venit cu %d tone de gunoi)", cam->nume, tone_gunoi_rmp2);
      log_event("RAMPA 2", log1); //trimitem log-ul

      pthread_mutex_lock(&mtx_rampa2);
      cantar_rampa2 += tone_gunoi_rmp2;
      pthread_mutex_unlock(&mtx_rampa2);
      sleep(func_rand(3, 6)); //timp random de descarcare

      snprintf(log2, sizeof(log2),"%s descarcat.", cam->nume);
      log_event("RAMPA 2", log2);

      //notificam camionul ca poate continua
      sem_post(&cam->sem_rampa_done);

      pthread_mutex_lock(&mtx_rampa2);
      camion_rampa2 = NULL; // setam camion_rampa2 la NULL, deoarece rampa ramane libera
      pthread_mutex_unlock(&mtx_rampa2);

      //eliberam rampa, poate intra alt camion
      sem_post(&sem_rampa2);
    }
    usleep(100000); //mica pauza pt CPU (0,1 sec), astfel incat sa nu mearga 100% pentru acest thread
  }
  snprintf(log1, sizeof(log1),"In total, la rampa 2 s-au descarcat %d tone de gunoi.", cantar_rampa2);
  log_event("RAMPA 2", log1);
  log_event("RAMPA 2", "Thread terminat.");
  return NULL;
}

//functie pentru thread-ul service
void* func_service(void* arg) {
  char log1[100], log2[100];
  while (!get_done()) {
    pthread_mutex_lock(&mtx_service); //ne rezervam dreptul exclusiv de a citi din camion_service (sa nu scrie alt thread cand noi citim)
    init_cam* cam = camion_service;
    camion_service = NULL; //"eliberam" variabila pentru noul camion
    pthread_mutex_unlock(&mtx_service);

    if (cam != NULL) { //daca camion_service contine un camion, il reparam
      snprintf(log1, sizeof(log1),"Reparare %s...", cam->nume);
      log_event("SERVICE", log1);

      sleep(func_rand(5, 10)); //timp de reparare
      snprintf(log2, sizeof(log2),"%s reparat.", cam->nume);
      log_event("SERVICE", log2);


      sem_post(&sem_service); //service-ul devine liber
      sem_post(&cam->sem_service_done); //notificam camionul ca e reparat si poate continua traseul
    }
    usleep(100000); //mica pauza pentru CPU
  }
  log_event("SERVICE", "Thread terminat.");
  return NULL;
}


//functie pentru thread-ul garaj
void* func_garaj(void *arg)
{
  init_cam *camioane = (init_cam *)arg; //primim vectorul de camioane ca si parametru
  char ora_str[6], log1[100], log2[100];
  int defect;

  while (!get_done()) {
    func_ora(ora_str); //aflam ora curenta simulata

    for (int i = 0; i < NR_CAMIOANE; i++) {
      init_cam *cam = &camioane[i];
      pthread_mutex_lock(&cam->mtx_state);

      if (cam->state == ST_CAM_IN_GARAJ) { //verificam toate camioanele pentru a stii cand ajung in garaj

        //prima plecare, camionul va fi sigur ok, nu are cum sa fie defect
        if (cam->a_fost_pe_traseu == 0) {

          //asteptam pana cand ora curenta >= decat ora de start
          if (strcmp(ora_str, cam->ora_start) >=0 ) {

            //deja camionul va ajunge pe traseu odata, schimbam variabila
            cam->a_fost_pe_traseu = 1;

            int ora_min = func_ora(ora_str);
            cam->ora_min_out_garaj = ora_min; //actualizam ora de iesire din garaj
            strcpy(cam->ora_str_out_garaj,  ora_str);

            float min_garaj_oras = 60.0 * dist_garaj_oras / cam -> vit_spre_oras;
            cam->ora_min_in_oras = ora_min + trunc(min_garaj_oras); //calculam ora la care trebuie sa ajunga in oras

            cam->state = ST_CAM_OUT_GARAJ; //schimbam starea (SUB MUTEX, dar este deschis mai sus si inchis mai jos :)) )

            snprintf(log1, sizeof(log1),"@%s %s pleaca la prima cursa.", ora_str, cam->nume);
            log_event("GARAJ", log1);
            snprintf(log2, sizeof(log2),"%s va ajunge in oras la ora @%02d:%02d.", cam->nume, cam->ora_min_in_oras / 60, cam->ora_min_in_oras % 60);
            log_event("GARAJ", log2);
          }
        }

        //de la a DOUA plecare incolo, camionul poate fi si defect
        else {
          if (strcmp(ora_str, cam->ora_str_in_garaj) >= 0) {

            // daca tocmai a fost reparat, nu poate fi defect din nou
            if (cam->tocmai_reparat == 1) {
              cam->tocmai_reparat = 0;  // resetam flag-ul
              defect = 0;               // fortam OK

            } else {
              defect = func_rand(0, 1);
            }

            if (defect) { //daca este defect intra la service
              snprintf(log1, sizeof(log1),"@%s %s DEFECT → service", ora_str, cam->nume);
              log_event("GARAJ", log1);

              cam->state = ST_CAM_IN_SERVICE;
            }
            else { //daca nu este defect pleaca in cursa
              snprintf(log2, sizeof(log2),"@%s %s OK → pleaca", ora_str, cam->nume);
              log_event("GARAJ", log2);

              int ora_min = func_ora(ora_str);
              cam->ora_min_out_garaj = ora_min;
              strcpy(cam->ora_str_out_garaj, ora_str); //actualizam ora cand pleaa din garaj

              float min_garaj_oras = 60.0 * dist_garaj_oras / cam->vit_spre_oras;
              cam->ora_min_in_oras = ora_min + trunc(min_garaj_oras); //calculam ora la care trebuie sa ajunga in oras

              cam->state = ST_CAM_OUT_GARAJ;

              snprintf(log1, sizeof(log1),"%s va ajunge in oras la ora @%02d:%02d.", cam->nume, cam->ora_min_in_oras / 60, cam->ora_min_in_oras % 60);
              log_event("GARAJ", log1);
            }
          }
        }
      }
      pthread_mutex_unlock(&cam->mtx_state); //deblocam mutex-ul
    }
    sleep(1);
  }
  log_event("GARAJ", "Thread terminat.");
  return NULL;
}


//functie pentru thread-urile camioanelor
void *func_thrd_cam(void *ptr)
{
  init_cam *msg;
  msg = (init_cam *) ptr;

  char log1[100], log2[100], log3[100], log4[100], log5[100];

  int  ora_min;
  char ora_str[6];

  sleep(1);
  snprintf(log1, sizeof(log1),"-- Pornire thread %s", msg->nume);
  log_event(msg->nume, log1); //trimitem log-ul

  int ora_delay = func_rand(0, msg->ora_max_delay);
  //printf(" * plecare ora %s + %d mins [max %d mins]\n", msg->ora_start, ora_delay, msg->ora_max_delay);
  int ora_start_h, ora_start_m;
  sscanf(msg->ora_start, "%d:%d", &ora_start_h, &ora_start_m);
  ora_start_m += ora_delay;
  if (ora_start_m >= 60) {
    ora_start_h += (int)trunc(ora_start_m/60);
    ora_start_m = ora_start_m%60;
  }
  char ora_start_s[6];
  sprintf(ora_start_s, "%02d:%02d", ora_start_h, ora_start_m);

  //actualizam ora de start pentru camion cu noua ora ce contine si delay-ul
  pthread_mutex_lock(&msg->mtx_state);
  strcpy(msg->ora_start, ora_start_s);
  pthread_mutex_unlock(&msg->mtx_state);

  // =====CALCULAM VITEZA SPRE ORAS, IN ORAS SI SPRE GARAJ=======
  int vit_spre_oras = func_rand(-msg->vit_spre_oras_var, msg->vit_spre_oras_var);
  //printf(" * viteza spre oras %d km/h + %d km/h [var +/-%d km/h]\n", msg->vit_spre_oras, vit_spre_oras, msg->vit_spre_oras_var);
  vit_spre_oras += msg->vit_spre_oras;

  int vit_in_oras = func_rand(-msg->vit_in_oras_var, msg->vit_in_oras_var);
  //printf(" * viteza in oras %d km/h + %d km/h [var +/-%d km/h]\n", msg->vit_in_oras, vit_in_oras, msg->vit_in_oras_var);
  vit_in_oras += msg->vit_in_oras;

  int vit_spre_garaj = func_rand(-msg->vit_spre_garaj_var, msg->vit_spre_garaj_var);
  //printf(" * viteza spre garaj %d km/h + %d km/h [var +/-%d km/h]\n", msg->vit_spre_garaj, vit_spre_garaj, msg->vit_spre_garaj_var);
  vit_spre_garaj += msg->vit_spre_garaj;

  //formam textele pentru log-uri
  snprintf(log2, sizeof(log2), " + plecarea va fi la ora %02d:%02d", ora_start_h, ora_start_m);
  snprintf(log3, sizeof(log3), " + viteza spre oras %d km/h", vit_spre_oras);
  snprintf(log4, sizeof(log4), " + viteza in oras %d km/h", vit_in_oras);
  snprintf(log5, sizeof(log5), " + viteza spre garaj %d km/h\n", vit_spre_garaj);

  //trimitem logurile la supervizor
  log_event(msg->nume, log2);
  log_event(msg->nume, log3);
  log_event(msg->nume, log4);
  log_event(msg->nume, log5);

  //aflam ora curenta
  ora_min = func_ora(ora_str);

  int  ora_min_out_oras, ora_min_in_garaj, state;
  char ora_str_in_oras[6];

  while (1) {
    //actualizam ora
    func_ora(ora_str);//actualizam ora curenta in fiecare ciclu

    pthread_mutex_lock(&msg->mtx_state);
    if (msg->numar_cicluri <= 0) { //daca camionul a terminat toate ciclurile se opreste
      pthread_mutex_unlock(&msg->mtx_state);
      break; //iesim din while(1)
    }

    state = msg->state; //citim protejat de mtx_state starea camionului
    pthread_mutex_unlock(&msg->mtx_state);

    switch (state) {

      case ST_CAM_IN_GARAJ:
        sleep(1); //aici nu facem nimic, logica acestei stari este implementata in functia thread-ului garaj
        break;

      case ST_CAM_IN_SERVICE:
        snprintf(log1, sizeof(log1), " @%s asteapta service", ora_str);
        log_event(msg->nume, log1); //trimitem la supervizor

        //asteapta sa se elibereze semaforul (adica sa se elibereze locul din service)
        sem_wait(&sem_service);

        //trimite camionul in service
        pthread_mutex_lock(&mtx_service);
        if (camion_service == NULL) {
          camion_service = msg;
        }
        pthread_mutex_unlock(&mtx_service);

        //asteapta sa fie reparat
        sem_wait(&msg->sem_service_done);

        snprintf(log1, sizeof(log1), " @%s a fost reparat.", ora_str);
        log_event(msg->nume, log1); //trimitem la supervizor

        //schimbam starea, camionul merge in garaj
        pthread_mutex_lock(&msg->mtx_state);
        msg->tocmai_reparat = 1; // pentru a evita "catalogarea" camionului ca si defect, imediat dupa ce acesta a iesit din service
        msg->state = ST_CAM_IN_GARAJ;
        pthread_mutex_unlock(&msg->mtx_state);
        break;

      case ST_CAM_OUT_GARAJ:
        ora_min = func_ora(ora_str); //afla ora curenta "simulata"

        // asteptam sa parcurga traseul garaj->oras
        if (ora_min >= msg->ora_min_in_oras) { // compara ora curenta cu ora la care ar trebui sa ajunga
          // modificare stare, retinem ora
          pthread_mutex_lock(&msg->mtx_state);
          msg->state = ST_CAM_IN_ORAS;
          pthread_mutex_unlock(&msg->mtx_state);

          //memoram ora sosirii in oras
          msg->ora_min_in_oras = ora_min;
          strcpy(ora_str_in_oras, ora_str);

          //generam o distanta pe care camionul o va parcurge in oras
          int distanta_in_oras = func_rand(3, 7);

          //calculam timpul petrecut in oras
          float timp_oras = 60.0*distanta_in_oras/vit_in_oras;
          ora_min_out_oras = ora_min + trunc(timp_oras);

          // ... notificare supervizor
          snprintf(log1, sizeof(log1), "@%s ajuns in oras.", ora_str);
          log_event(msg->nume, log1); //trimitem la supervizor
          snprintf(log2, sizeof(log2), "va ajunge la pod la ora @%02d:%02d.", (int)trunc(ora_min_out_oras/60), ora_min_out_oras%60);
          log_event(msg->nume, log2);
        }
        break;

      case ST_CAM_IN_ORAS:
        ora_min = func_ora(ora_str); //afla ora curenta "simulata"

        // asteptam sa parcurga traseul prin oras
        if (ora_min >= ora_min_out_oras) { //camionul a terminat colectarea prin oras
          pthread_mutex_lock(&msg->mtx_state);
          msg->state = ST_CAM_OUT_ORAS; // va alege drumul spre pod
          pthread_mutex_unlock(&msg->mtx_state);


          //log la iesirea din oras
          snprintf(log1, sizeof(log1), " @%s iese din oras.", ora_str);
          log_event(msg->nume, log1); //trimitem la supervizor
        }
        break;

      case ST_CAM_OUT_ORAS:
        //camionul a iesit din oras si trebuie sa isi aleaga un drum catre pod (sunt 3 drumuri disponibile)
        ora_min = func_ora(ora_str); //actualizam ora curenta

        int drum = func_rand(1, 3); //alegem un drum aleator
        if (drum == 1) {
          pthread_mutex_lock(&msg->mtx_state);
          msg->state = ST_CAM_SEMAF1;
          pthread_mutex_unlock(&msg->mtx_state);
        }
        if (drum == 2) {
          pthread_mutex_lock(&msg->mtx_state);
          msg->state = ST_CAM_SEMAF2;
          pthread_mutex_unlock(&msg->mtx_state);
        }
        if (drum == 3) {
          pthread_mutex_lock(&msg->mtx_state);
          msg->state = ST_CAM_SEMAF3;
          pthread_mutex_unlock(&msg->mtx_state);
        }

        snprintf(log1, sizeof(log1), " @%s a ales drumul %d spre pod.", ora_str, drum);
        log_event(msg->nume, log1); //trimitem la supervizor
        break;

      case ST_CAM_SEMAF1:
      case ST_CAM_SEMAF2:
      case ST_CAM_SEMAF3:
        ora_min = func_ora(ora_str); //actualizam ora
        //camionul asteapta sa intre pe pod
        snprintf(log1, sizeof(log1), " @%s asteapta la semafor (vine de pe drumul %d)", ora_str, (state - ST_CAM_SEMAF1 + 1));  //(state-ST_CAM_SEMAF1+1) va da nr drumului (1, 2 sau 3)
        log_event(msg->nume, log1); //trimitem la supervizor

        //asteapta sa se elibereze una dintre cele 2 benzi
        sem_wait(&sem_pod);

        pthread_mutex_lock(&msg->mtx_state);
        msg->state =  ST_CAM_POD; //camionul trece pe pod
        pthread_mutex_unlock(&msg->mtx_state);
        snprintf(log1, sizeof(log1), " @%s a intrat pe pod.", ora_str);
        log_event(msg->nume, log1);
        break;

      case ST_CAM_POD: {
        int t_random = func_rand(2, 5); //generam un timp aleator pe care camionul il va pentrece pe pod
        sleep(t_random); //simulam timpul de traversare a podului

        //eliberam banda podului
        sem_post(&sem_pod);

        ora_min = func_ora(ora_str); //actualizam ora curenta
        snprintf(log1, sizeof(log1), " @%s a iesit de pe pod.", ora_str);
        log_event(msg->nume, log1);

        //alegem rampa aleator
        int rampa = func_rand(1, 2);

        if (rampa == 1) {
          snprintf(log1, sizeof(log1), " @%s asteapta rampa 1", ora_str);
          log_event(msg->nume, log1);
          sem_wait(&sem_rampa1); //camionul asteapta pana se elibereaza rampa 1

          pthread_mutex_lock(&mtx_rampa1);
          camion_rampa1 = msg; //mutex-ul va proteja aceasta variabila care va fi folosita de functia thread-ului rampa1 penutr a prelua acolo din ea numele camionului care vine la rampa
          pthread_mutex_unlock(&mtx_rampa1);

          pthread_mutex_lock(&msg->mtx_state);
          msg->state =  ST_CAM_RAMPA1; //schimbam starea
          pthread_mutex_unlock(&msg->mtx_state);


        } else {
          snprintf(log1, sizeof(log1), " @%s asteapta rampa 2", ora_str);
          log_event(msg->nume, log1);
          sem_wait(&sem_rampa2);

          pthread_mutex_lock(&mtx_rampa2);
          camion_rampa2 = msg; //mutex-ul va proteja aceasta variabila care va fi folosita de functia thread-ului rampa2 penutr a prelua acolo din ea numele camionului care vine la rampa
          pthread_mutex_unlock(&mtx_rampa2);

          pthread_mutex_lock(&msg->mtx_state);
          msg->state =  ST_CAM_RAMPA2; //schimbam starea
          pthread_mutex_unlock(&msg->mtx_state);
        }
        break;
      }

      case ST_CAM_RAMPA1:
      case ST_CAM_RAMPA2:
        //camionul asteapta sa fie descarcat
        sem_wait(&msg->sem_rampa_done);

        //dupa ce rampa va termina, va debloca semaforul si camionul va trece la urmatoarea stare
        pthread_mutex_lock(&msg->mtx_state);
        msg->state =  ST_CAM_TO_GARAJ;
        pthread_mutex_unlock(&msg->mtx_state);
        break;

      case ST_CAM_TO_GARAJ: {
        ora_min = func_ora(ora_str);

        //calculam ora la care trebuie sa ajunga din nou in garaj
        float min_rampa_garaj = 60.0*dist_rampa_garaj/vit_spre_garaj;
        ora_min_in_garaj = ora_min + trunc(min_rampa_garaj);

        snprintf(log1, sizeof(log1), " @%s pleaca spre garaj", ora_str);
        log_event(msg->nume, log1);
        snprintf(log2, sizeof(log2), "va ajunge in garaj la @%02d:%02d.", (int)trunc(ora_min_in_garaj/60), ora_min_in_garaj%60);
        log_event(msg->nume, log2);

        // Scadem un ciclu si memoram si ora la care trebuie sa ajunga in garaj
        pthread_mutex_lock(&msg->mtx_state);
        sprintf(msg->ora_str_in_garaj, "%02d:%02d", (int)trunc(ora_min_in_garaj/60), ora_min_in_garaj%60);
        msg->numar_cicluri --;

        //daca a terminat ciclurile, nu mai intra in DRUM_SPRE_GARAJ
        if (msg->numar_cicluri == 0) {
          msg->state = ST_CAM_DONE; // stare TERMINAT
          pthread_mutex_unlock(&msg->mtx_state);

          snprintf(log1, sizeof(log1), " %s a terminat toate ciclurile.\n", ora_str);
          log_event(msg->nume, log1);
          return NULL; //iesire directa din thread
        }

        //altfel, merge spre garaj
        msg->state = ST_CAM_DRUM_SPRE_GARAJ;
        pthread_mutex_unlock(&msg->mtx_state);

        snprintf(log1, sizeof(log1), "mai are %d cicluri pana termina.\n", msg->numar_cicluri);
        log_event(msg->nume, log1);

        break;
      }
      case ST_CAM_DRUM_SPRE_GARAJ: {
        //asteptam sa parcurga drumul de la rampa la garaj
        if (strcmp(ora_str, msg->ora_str_in_garaj) >= 0) {

          pthread_mutex_lock(&msg->mtx_state);
          msg->state = ST_CAM_IN_GARAJ;
          pthread_mutex_unlock(&msg->mtx_state);

          snprintf(log1, sizeof(log1), " @%s a ajuns în garaj.", ora_str);
          log_event(msg->nume, log1);
        }
        break;
      }

      case ST_CAM_DONE:
        //camionul a terminat, thread-ul se termina
        pthread_mutex_lock(&msg->mtx_state);
        msg->numar_cicluri = 0;
        pthread_mutex_unlock(&msg->mtx_state);

        return NULL; //iesim direct din thread

    }  // switch

  }  // while

  return 0;
}