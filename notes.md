## notes


- implementovat start compute na vsech uzlech
- nemelo by to byt postavene na znalosti leadera
- killed uzel by nemel odebirat rabbit ma auto acknowledgement, takze nemusime posilat acky na zpravu, hodne resit ty timeouts
- mela by byt zaloha rabbitMQ, aby kdyz lehne rabbit, tak se mi nezhrouti system - umi bezit v clusteru, vic podu rabbit, resistent pri vypadku - nastavit sync mezi nimi
- funkcni body
  - uprava topologie - odebrani se nesesype
  - kill
  - odpojeni site nodu, zastaveni nodu, sestreleni virtualu
- zpozdovani prichozy a odchozi fronty variabilne pres rest je lepsi
- problematicke topologie na test - fullmesh, ring
- zamerit se na vypadky uzlu - kill, shozeni VM --> tam by nemel byt rozdil
- cela ta appka low coupling na zaklade restu
- vyresit pouzivani lamport hodin
- na konec - reseni topologie pri joinu - nice to have